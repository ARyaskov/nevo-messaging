import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { test } from "node:test"
import { PgOutboxStore, type PgClient } from "../src/common/pg-stores"
import { Outbox } from "../src/common/outbox"

const pgUrl = process.env["NEVO_TEST_PG_URL"]

test("a competing PostgreSQL outbox claim skips the entire locked partition", { skip: !pgUrl }, async () => {
  const { Client } = require("pg")
  const first = new Client({ connectionString: pgUrl })
  const second = new Client({ connectionString: pgUrl })
  await Promise.all([first.connect(), second.connect()])
  const table = `test_outbox_${randomUUID().replaceAll("-", "")}`
  const owner = new PgOutboxStore({ client: first as PgClient, table })
  const competitor = new PgOutboxStore({ client: second as PgClient, table })
  try {
    await owner.migrate()
    for (const id of ["a", "b"]) {
      await owner.save({
        id,
        serviceName: "catalog",
        method: "changed",
        params: {},
        partitionKey: "same",
        createdAt: 1,
        attempts: 0,
        status: "pending"
      })
    }
    await first.query("BEGIN")
    assert.deepEqual(
      (await owner.listPending(1)).map((row) => row.id),
      ["a"]
    )
    assert.deepEqual(await competitor.listPending(1), [])
    await owner.markPublished("a")
    await first.query("COMMIT")
    assert.deepEqual(
      (await competitor.listPending(1)).map((row) => row.id),
      ["b"]
    )
    await competitor.markPublished("b")
    for (const id of ["z", "d", "c"]) {
      await owner.save({ id, serviceName: "catalog", method: "changed", params: {}, createdAt: 2, attempts: 0, status: "pending" })
    }
    assert.deepEqual(
      (await owner.listPending(2)).map((row) => row.id),
      ["c", "d"]
    )
  } finally {
    await first.query("ROLLBACK")
    await first.query(`DROP TABLE IF EXISTS "${table}"`)
    await Promise.all([first.end(), second.end()])
  }
})

test("PgOutboxStore finalizes mixed independent outcomes in one fenced update", { skip: !pgUrl }, async () => {
  const { Client } = require("pg")
  const client = new Client({ connectionString: pgUrl })
  await client.connect()
  const table = `test_outbox_batch_${randomUUID().replaceAll("-", "")}`
  const updates: string[] = []
  const db: PgClient = {
    query(sql, args) {
      if (sql.trimStart().startsWith("UPDATE")) updates.push(sql)
      return client.query(sql, args)
    }
  }
  try {
    const store = new PgOutboxStore({ client: db, table })
    const other = new PgOutboxStore({ client, table })
    await store.migrate()
    const outbox = new Outbox(
      store,
      {
        async emit() {
          assert.fail("independent records should be sent as a batch")
        },
        async emitBatch(items) {
          return items.map((item) => (item.method === "bad" ? { ok: false, error: "rejected" } : { ok: true }))
        }
      },
      { maxAttempts: 1 }
    )
    const held = await outbox.enqueue("svc", "held", {})
    assert.equal((await other.listPending(1))[0].id, held)
    const good = await outbox.enqueue("svc", "good", {})
    const bad = await outbox.enqueue("svc", "bad", {})
    assert.deepEqual(await outbox.flushOnce(), { published: 1, failed: 1 })
    assert.equal(updates.length, 1)

    const stale = await store.markBatch([{ id: held, published: true }], 1)
    assert.equal(stale[0].owned, false)
    const saved = await client.query(`SELECT id, status, attempts, last_error FROM "${table}" ORDER BY id`)
    const byId = new Map(saved.rows.map((row: { id: string }) => [row.id, row]))
    assert.deepEqual(byId.get(held), { id: held, status: "pending", attempts: 0, last_error: null })
    assert.deepEqual(byId.get(good), { id: good, status: "published", attempts: 0, last_error: null })
    assert.deepEqual(byId.get(bad), { id: bad, status: "failed", attempts: 1, last_error: "rejected" })
  } finally {
    await client.query(`DROP TABLE IF EXISTS "${table}"`)
    await client.end()
  }
})
