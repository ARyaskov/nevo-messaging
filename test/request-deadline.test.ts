import { test } from "node:test"
import assert from "node:assert/strict"
import { ClientRuntime } from "../src/common/client-runtime"
import { ErrorCode } from "../src/common/error-code"
import { Observable } from "rxjs"
import { NevoKafkaClient } from "../src/transports/kafka/nevo-kafka.client"
const spec = { serviceName: "orders", method: "list", params: {} }

test("an already cancelled query cannot return a cached response", async () => {
  const rt = new ClientRuntime({ idempotency: { enabled: true }, devtools: false }, { transport: "test" })
  const opts = { idempotencyKey: "cached" }
  const call = { ...spec, opts, send: async () => ({ params: { result: 42 } }) }
  assert.equal(await rt.query(call), 42)
  assert.equal(await rt.query({ ...call, send: async () => assert.fail("expected a cache hit") }), 42)
  await assert.rejects(rt.query({ ...call, opts: { ...opts, signal: AbortSignal.abort() } }), { code: ErrorCode.CANCELLED })
  await rt.close()
})

test("synchronous work cannot outrun the deadline timer and dispatch a late request", async () => {
  const rt = new ClientRuntime({ devtools: false }, { transport: "test" })
  const original = rt.encodeSync("list", {}, "query")
  rt.encode = async () => {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 25)
    return original
  }
  for (const opts of [{ deadlineMs: 5 }, { attemptTimeoutMs: 5, maxAttempts: 1 }]) {
    let sent = false
    await assert.rejects(
      rt.query({
        ...spec,
        opts,
        send: async () => {
          sent = true
        }
      }),
      { code: ErrorCode.TIMEOUT }
    )
    assert.equal(sent, false)
  }
  await rt.close()
})

test("the operation deadline interrupts retry backoff and does not dispatch another attempt", async () => {
  const rt = new ClientRuntime({ retry: { maxAttempts: 4, baseMs: 5000, jitter: false }, devtools: false }, { transport: "test" })
  let calls = 0
  await assert.rejects(
    rt.query({
      ...spec,
      opts: { deadlineMs: 40 },
      send: async () => {
        calls++
        throw new Error("timeout")
      }
    }),
    { code: ErrorCode.TIMEOUT }
  )
  assert.equal(calls, 1)
  await rt.close()
})

test("a timed out attempt may retry under the total deadline with one stable key", async () => {
  const rt = new ClientRuntime({ retry: { baseMs: 0 }, devtools: false }, { transport: "test" })
  const keys: string[] = []
  const result = await rt.query({
    ...spec,
    opts: { deadlineMs: 3000, attemptTimeoutMs: 30, maxAttempts: 2 },
    send: async (req, n, signal) => {
      keys.push(req.meta.idempotencyKey!)
      if (n === 1) return new Promise((_, reject) => signal!.addEventListener("abort", () => reject(new Error("interrupted"))))
      return { params: { result: 42 } }
    }
  })
  assert.equal(result, 42)
  assert.equal(keys.length, 2)
  assert.equal(keys[0], keys[1])
})

test("deadline during encoding never dispatches the abandoned request", async () => {
  const rt = new ClientRuntime({ devtools: false }, { transport: "test" })
  const original = rt.encodeSync("list", {}, "query")
  const hold = Promise.withResolvers<typeof original>()
  rt.encode = () => hold.promise
  let sent = false
  await assert.rejects(
    rt.query({
      ...spec,
      opts: { deadlineMs: 20 },
      send: async () => {
        sent = true
      }
    }),
    { code: ErrorCode.TIMEOUT }
  )
  hold.resolve(original)
  await new Promise((r) => setImmediate(r))
  assert.equal(sent, false)
})

test("Kafka cancellation unsubscribes the reply observable", async () => {
  let disposed = false
  const entered = Promise.withResolvers<void>()
  const controller = new AbortController()
  const client = new NevoKafkaClient(
    {
      subscribeToResponseOf() {},
      send() {
        return new Observable(() => {
          entered.resolve()
          return () => {
            disposed = true
          }
        })
      },
      async close() {}
    } as any,
    ["orders"],
    { devtools: false }
  )
  try {
    const result = client.query("orders", "list", {}, { signal: controller.signal })
    await entered.promise
    controller.abort()
    await assert.rejects(result, { code: ErrorCode.CANCELLED })
    assert.equal(disposed, true)
  } finally {
    await client.close()
  }
})

test("Socket.IO ignores a late acknowledgment after cancellation", async () => {
  const { NevoSocketClient } = await import("../src/transports/socket-io/nevo-socket.client")
  const entered = Promise.withResolvers<(err: unknown, value: unknown) => void>()
  const socket = new NevoSocketClient({ orders: "http://localhost" }, { devtools: false })
  ;(socket as any).getSocket = () => ({
    timeout() {
      return this
    },
    emit(_event: string, _request: any, ack: any) {
      entered.resolve(ack)
    }
  })
  const ctrl = new AbortController()
  const result = socket.query("orders", "list", {}, { signal: ctrl.signal })
  const ack = await entered.promise
  ctrl.abort()
  await assert.rejects(result, { code: ErrorCode.CANCELLED })
  ack(null, { params: { result: "late" } })
  await socket.close()
})

test(
  "NATS releases the dedicated inbox after abort and the client still works",
  { skip: !process.env.NEVO_TEST_NATS_URL, timeout: 8000 },
  async () => {
    const { NevoNatsClient } = await import("../src/transports/nats/nevo-nats.client")
    const { JsonCodec } = await import("../src/common/codec")
    const service = "deadline-" + crypto.randomUUID()
    const codec = new JsonCodec()
    const client = await NevoNatsClient.create([service], { servers: [process.env.NEVO_TEST_NATS_URL!], codec, devtools: false })
    const nc = await client.ensureConnection()
    const sub = nc.subscribe(service + "-events")
    try {
      const ctrl = new AbortController()
      const result = client.query(service, "list", {}, { signal: ctrl.signal })
      const iterator = sub[Symbol.asyncIterator]()
      const first = await iterator.next()
      ctrl.abort()
      await assert.rejects(result, { code: ErrorCode.CANCELLED })
      first.value.respond(codec.encode({ params: { result: "late" } }))
      const next = client.query(service, "list", {}, { deadlineMs: 2000 })
      const second = await iterator.next()
      second.value.respond(codec.encode({ params: { result: "fresh" } }))
      assert.equal(await next, "fresh")
    } finally {
      sub.unsubscribe()
      await client.close()
    }
  }
)
