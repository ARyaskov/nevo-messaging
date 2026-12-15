import assert from "node:assert/strict"
import { test } from "node:test"
import { InMemoryOutboxStore, Outbox } from "../src/common/outbox"
import type { OutboxRecord } from "../src/common/outbox"
import { setImmediate as yieldEventLoop } from "node:timers/promises"

test("outbox start is idempotent across a stop and restart during a flush", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] })
  const { promise, resolve } = Promise.withResolvers<OutboxRecord[]>()
  const store = new InMemoryOutboxStore()
  const outbox = new Outbox(store, { emit: async () => {} }, { intervalMs: 10 })
  const flush = t.mock.method(store, "listPending", () => promise)
  outbox.start()
  outbox.start()
  t.mock.timers.tick(10)
  assert.equal(flush.mock.callCount(), 1)
  outbox.stop()
  outbox.start()
  t.mock.timers.tick(10)
  assert.equal(flush.mock.callCount(), 1)
  resolve([])
  await yieldEventLoop()
  t.mock.timers.tick(10)
  assert.equal(flush.mock.callCount(), 2)
  outbox.stop()
})

test("outbox drains a hot partition on successive passes within one poll interval", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] })
  const store = new InMemoryOutboxStore()
  const listPending = store.listPending.bind(store)
  // PostgreSQL returns only the partition head on each pass.
  const list = t.mock.method(store, "listPending", () => listPending(1))
  const sent: string[] = []
  const outbox = new Outbox(
    store,
    {
      async emit(_service, method) {
        sent.push(method)
      }
    },
    { intervalMs: 1_000, drainBudgetMs: Number.POSITIVE_INFINITY }
  )
  for (const method of ["first", "second", "third"]) await outbox.enqueue("svc", method, {}, { partitionKey: "ordered" })
  outbox.start()
  t.mock.timers.tick(1_000)
  await yieldEventLoop()
  assert.deepEqual(sent, ["first", "second", "third"])
  assert.equal(list.mock.callCount(), 4, "the burst stops when no rows are returned")
  outbox.stop()
})

test("outbox waits the retry interval after a mixed success and transient failure", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] })
  const sent: string[] = []
  const outbox = new Outbox(
    new InMemoryOutboxStore(),
    {
      async emit(_service, method) {
        sent.push(method)
        if (method === "bad") throw new Error("retry later")
      }
    },
    { intervalMs: 1_000 }
  )
  await outbox.enqueue("svc", "ok", {})
  await outbox.enqueue("svc", "bad", {})
  outbox.start()
  t.mock.timers.tick(1_000)
  await yieldEventLoop()
  assert.deepEqual(sent, ["ok", "bad"])
  t.mock.timers.tick(1_000)
  await yieldEventLoop()
  assert.deepEqual(sent, ["ok", "bad", "bad"])
  outbox.stop()
})

test("outbox backs off only on empty polls and resets the interval after work", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] })
  const store = new InMemoryOutboxStore()
  const list = t.mock.method(store, "listPending")
  const outbox = new Outbox(store, { emit: async () => {} }, { intervalMs: 1000, maxIdleIntervalMs: 2000, drainBudgetMs: 0 })
  outbox.start()
  t.mock.timers.tick(1000)
  await yieldEventLoop()
  t.mock.timers.tick(1000)
  assert.equal(list.mock.callCount(), 1)
  await outbox.enqueue("svc", "ready", {})
  t.mock.timers.tick(1000)
  await yieldEventLoop()
  assert.equal(list.mock.callCount(), 2)
  t.mock.timers.tick(1000)
  assert.equal(list.mock.callCount(), 3)
  outbox.stop()
})
