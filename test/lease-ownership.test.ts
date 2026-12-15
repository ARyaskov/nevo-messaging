import { test } from "node:test"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { ErrorCode } from "../src/common/error-code"
import { MessagingError } from "../src/common/errors"
import { InMemoryEventStore } from "../src/common/event-store"
import { Inbox } from "../src/common/inbox"
import { PgEventStore, PgInboxStore, PgWorkflowLock } from "../src/common/pg-stores"
import { WorkflowEngine } from "../src/common/workflow"

const pgUrl = process.env["NEVO_TEST_PG_URL"]
const pgOptions = { skip: !pgUrl, timeout: 10_000 }

test("WorkflowEngine aborts active work when renewal returns false", { timeout: 3_000 }, async () => {
  const store = new InMemoryEventStore()
  const engine = new WorkflowEngine({
    store,
    lockLeaseMs: 1_000,
    lock: {
      acquire: async () => true,
      renew: async () => false,
      release: async () => {}
    }
  })
  let secondStep = false
  const keepAlive = setTimeout(() => {}, 2_000)
  try {
    engine.register("flow", async (ctx) => {
      await ctx.step(
        "waiting",
        () =>
          new Promise<void>((resolve) => {
            ctx.signal.addEventListener("abort", () => resolve(), { once: true })
          })
      )
      await ctx.step("later", () => {
        secondStep = true
      })
    })
    const started = await engine.start("flow", {})
    assert.equal(started.status, "suspended")
    assert.equal(secondStep, false)
    assert.deepEqual(
      (await store.read()).map((event) => event.type),
      ["workflow.started"]
    )
  } finally {
    clearTimeout(keepAlive)
  }
})

test("PgInboxStore rejects completion by a former claim owner and rolls back its projection", pgOptions, async () => {
  const { Client } = require("pg")
  const db = new Client({ connectionString: pgUrl })
  const oldTx = new Client({ connectionString: pgUrl })
  const schema = `inbox_lease_${randomUUID().replaceAll("-", "")}`
  await Promise.all([db.connect(), oldTx.connect()])
  try {
    await db.query(`CREATE SCHEMA "${schema}"`)
    await db.query(`CREATE TABLE "${schema}".projection (owner text NOT NULL)`)
    const store = new PgInboxStore({ client: db, schema })
    await store.migrate()
    const oldInbox = new Inbox({ store })
    const newInbox = new Inbox({ store })
    const oldEntered = Promise.withResolvers<void>()
    const oldMayFinish = Promise.withResolvers<void>()
    const newEntered = Promise.withResolvers<void>()
    const newMayFinish = Promise.withResolvers<void>()
    await oldTx.query("BEGIN")
    const old = oldInbox.dedupe(
      "event",
      async () => {
        await oldTx.query(`INSERT INTO "${schema}".projection VALUES ('old')`)
        oldEntered.resolve()
        await oldMayFinish.promise
        return "old"
      },
      {
        tx: async (complete) => {
          try {
            await complete(oldTx)
            await oldTx.query("COMMIT")
          } catch (err) {
            await oldTx.query("ROLLBACK")
            throw err
          }
        }
      }
    )
    const rejectedOld = assert.rejects(
      old,
      (err: unknown) => err instanceof MessagingError && err.code === ErrorCode.SERVICE_UNAVAILABLE && err.retryable
    )
    void rejectedOld.catch(() => {})
    await Promise.race([oldEntered.promise, old])

    await db.query(`UPDATE "${schema}".nevo_inbox SET seen_at = NOW() - INTERVAL '2 minutes'`)
    const current = newInbox.dedupe("event", async () => {
      newEntered.resolve()
      await newMayFinish.promise
      await db.query(`INSERT INTO "${schema}".projection VALUES ('new')`)
      return "new"
    })
    await Promise.race([newEntered.promise, current])
    try {
      oldMayFinish.resolve()
      await rejectedOld
      assert.equal(await store.isDone("event"), false)
    } finally {
      newMayFinish.resolve()
      await current
    }
    assert.equal(await newInbox.dedupe("event", async () => assert.fail("completed event re-executed")), "new")
    assert.deepEqual((await db.query(`SELECT owner FROM "${schema}".projection`)).rows, [{ owner: "new" }])
  } finally {
    await oldTx.query("ROLLBACK")
    await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
    await Promise.all([db.end(), oldTx.end()])
  }
})

test("PgWorkflowLock fences history writes when a competing engine takes an expired lease", pgOptions, async () => {
  const { Client } = require("pg")
  const db = new Client({ connectionString: pgUrl })
  const schema = `workflow_lease_${randomUUID().replaceAll("-", "")}`
  await db.connect()
  try {
    await db.query(`CREATE SCHEMA "${schema}"`)
    const store = new PgEventStore({ client: db, schema })
    const lock = new PgWorkflowLock({ client: db, schema })
    await store.migrate()
    await lock.migrate()
    const oldEntered = Promise.withResolvers<void>()
    const oldMayFinish = Promise.withResolvers<void>()
    const newEntered = Promise.withResolvers<void>()
    const newMayFinish = Promise.withResolvers<void>()
    const first = new WorkflowEngine({ store, lock })
    const second = new WorkflowEngine({ store, lock })
    const tokens: bigint[] = []
    first.register("flow", async (ctx) => {
      tokens.push(ctx.fencingToken!)
      await ctx.step("effect", async () => {
        oldEntered.resolve()
        await oldMayFinish.promise
        return "old"
      })
      await ctx.step("later", () => assert.fail("stale executor started another step"))
    })
    second.register("flow", (ctx) =>
      ctx.step("effect", async () => {
        tokens.push(ctx.fencingToken!)
        newEntered.resolve()
        await newMayFinish.promise
        return "new"
      })
    )
    const old = first.start("flow", {}, { workflowId: "shared" })
    await Promise.race([oldEntered.promise, old])
    await db.query(`UPDATE "${schema}".nevo_workflow_locks SET expires_at = NOW() - INTERVAL '1 second'`)
    const current = second.resume("shared")
    await Promise.race([newEntered.promise, current])
    try {
      oldMayFinish.resolve()
      assert.equal((await old).status, "suspended")
      assert.deepEqual(
        (await store.read()).map((event) => event.type),
        ["workflow.started"]
      )
    } finally {
      newMayFinish.resolve()
      await current
    }
    assert.deepEqual(await current, { status: "completed", result: "new" })
    const next = await lock.acquireFenced("shared", "after-release", 10000)
    assert.ok(next && next > tokens[1] && tokens[1] > tokens[0])
    const history = await store.read()
    assert.deepEqual(
      history.map((event) => event.type),
      ["workflow.started", "workflow.step.completed", "workflow.completed"]
    )
    assert.deepEqual(history[1].payload, { name: "effect", result: "new" })
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
    await db.end()
  }
})
