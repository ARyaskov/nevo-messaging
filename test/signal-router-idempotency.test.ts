import { test } from "node:test"
import assert from "node:assert/strict"
import { createSignalRouterDecorator, bindSignalRouterForTesting } from "../src/signal-router.utils"
import { addSignalMetadata } from "../src/signal.decorator"
import { RedisIdempotencyStore } from "../src/common/idempotency-store"
import { fakeIdempotencyRedis as fakeRedis } from "./helpers/fake-idempotency-redis"
import { ClientRuntime } from "../src/common/client-runtime"
import { JsonCodec } from "../src/common/codec"
import { MessagingError } from "../src/common/errors"
import { ErrorCode } from "../src/common/error-code"
import { AuditLog, InMemoryAuditSink } from "../src/common/audit-log"
import { TenantPolicyRegistry, setTenantPolicyRegistry, getTenantPolicyRegistry } from "../src/common/tenant-policy"
import type { MessageResponse } from "../src/common/types"

/** Build a `handleSignalMessage`-style entrypoint wired to a service instance. */
function buildRouter(serviceType: any, serviceInstance: any, signalName: string, methodName: string, options?: Record<string, unknown>) {
  class Ctrl {
    svc: any = serviceInstance
  }
  addSignalMetadata(Ctrl, signalName, methodName)
  const opts: any = { serviceName: "router", tracing: { enabled: false }, devtools: false, ...options }
  const decorate = createSignalRouterDecorator(
    serviceType,
    opts,
    (data: any) => ({ method: data.method, params: data.params, uuid: data.uuid, meta: data.meta }),
    () => {}
  )
  decorate(Ctrl)
  bindSignalRouterForTesting(Ctrl, opts)
  const ctrl: any = new Ctrl()
  return (data: any) => ctrl.handleSignalMessage(data) as Promise<MessageResponse>
}

test("signal-router: concurrent same-key requests execute the handler exactly once", async () => {
  let calls = 0
  let release!: () => void
  const gate = new Promise<void>((r) => {
    release = r
  })
  class Svc {
    async run() {
      calls++
      await gate
      return { n: calls }
    }
  }
  const store = new RedisIdempotencyStore<MessageResponse>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run", { idempotencyStore: store })

  // Same wire-level idempotency key, distinct envelope uuids (as a timeout-retry
  // would produce). Both should collapse to a single handler invocation.
  const msg = (uuid: string) => ({ method: "echo.run", params: {}, uuid, meta: { idempotencyKey: "same-key" } })
  const p1 = handle(msg("u1"))
  const p2 = handle(msg("u2"))
  await new Promise((r) => setTimeout(r, 25)) // let both reach their claim/await point
  release()
  const [r1, r2] = await Promise.all([p1, p2])

  assert.equal(calls, 1, "handler must run exactly once for the same idempotency key")
  assert.deepEqual(r1.params.result, r2.params.result, "both callers see the same result")
  assert.deepEqual(r1.params.result, { n: 1 })
})

test("signal-router: concurrent same-key requests dedup with only the in-process L1 (no distributed store)", async () => {
  let calls = 0
  let release!: () => void
  const gate = new Promise<void>((r) => {
    release = r
  })
  class Svc {
    async run() {
      calls++
      await gate
      return { n: calls }
    }
  }
  // No idempotencyStore — exactly-once relies on in-process leader election.
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run")
  const msg = (uuid: string) => ({ method: "echo.run", params: {}, uuid, meta: { idempotencyKey: "k2" } })
  const p1 = handle(msg("u1"))
  const p2 = handle(msg("u2"))
  await new Promise((r) => setTimeout(r, 25))
  release()
  const [r1, r2] = await Promise.all([p1, p2])

  assert.equal(calls, 1, "in-process leader election must dedup same-key concurrency")
  assert.deepEqual(r1.params.result, r2.params.result)
})

test("signal-router: tenant kill-switch denies on the live path (before dispatch)", async () => {
  setTenantPolicyRegistry(new TenantPolicyRegistry())
  getTenantPolicyRegistry().setEnabled("router", "evicted", false, "non-payment")
  try {
    let calls = 0
    class Svc {
      async run() {
        calls++
        return "ok"
      }
    }
    const handle = buildRouter(Svc, new Svc(), "echo.run", "run")

    const r = await handle({ method: "echo.run", params: {}, uuid: "t1", meta: { tenantId: "evicted" } })
    assert.equal(r.params.result, "error")
    assert.equal(r.params.error?.code, ErrorCode.UNAUTHORIZED)
    assert.match(r.params.error?.message ?? "", /evicted/)
    assert.equal(calls, 0, "handler must not run for a disabled tenant")

    // A non-disabled tenant on the same service is unaffected.
    const ok = await handle({ method: "echo.run", params: {}, uuid: "t2", meta: { tenantId: "good" } })
    assert.equal(ok.params.result, "ok")
    assert.equal(calls, 1)
  } finally {
    getTenantPolicyRegistry().clear()
  }
})

test("signal-router: wire-level idempotency key dedups across two simulated replicas", async () => {
  let calls = 0
  // Replica identity lives on the service, not the payload: a real retry resends
  // identical params, and differing params under one key are now a conflict.
  class Svc {
    constructor(private readonly replica = "?") {}
    async run() {
      calls++
      return { handledBy: this.replica, n: calls }
    }
  }
  // Two routers with independent L1 caches + in-flight maps, sharing ONE Redis.
  const sharedRedis = fakeRedis()
  const storeA = new RedisIdempotencyStore<any>({ client: sharedRedis, enabled: true, ttlMs: 60_000 })
  const storeB = new RedisIdempotencyStore<any>({ client: sharedRedis, enabled: true, ttlMs: 60_000 })
  const replicaA = buildRouter(Svc, new Svc("A"), "echo.run", "run", { idempotencyStore: storeA })
  const replicaB = buildRouter(Svc, new Svc("B"), "echo.run", "run", { idempotencyStore: storeB })

  // Same idempotency key and payload, different uuids — exactly what a client retry
  // after a timeout sends. Replica B must serve replica A's stored result, not re-run.
  const msg = (uuid: string) => ({ method: "echo.run", params: { order: 42 }, uuid, meta: { idempotencyKey: "order-42" } })
  const r1 = await replicaA(msg("uuid-1"))
  const r2 = await replicaB(msg("uuid-2"))

  assert.equal(calls, 1, "handler ran on exactly one replica")
  assert.deepEqual(r1.params.result, r2.params.result)
  assert.equal((r2.params.result as any).handledBy, "A", "replica B returned replica A's cached result")
})

test("signal-router returns a retryable pending outcome while a second replica is still running", async () => {
  const started = Promise.withResolvers<void>()
  const finish = Promise.withResolvers<void>()
  let calls = 0
  class Svc {
    constructor(private readonly hold: boolean) {}
    async run() {
      calls++
      if (this.hold) {
        started.resolve()
        await finish.promise
      }
      return { total: 9007199254740993n }
    }
  }
  const shared = fakeRedis()
  const storeA = new RedisIdempotencyStore<MessageResponse>({ client: shared })
  const storeB = new RedisIdempotencyStore<MessageResponse>({ client: shared })
  const awaitResult = storeB.awaitResult.bind(storeB)
  storeB.awaitResult = (key) => awaitResult(key, { timeoutMs: 10, pollMs: 5 })
  const a = buildRouter(Svc, new Svc(true), "echo.run", "run", { idempotencyStore: storeA })
  const b = buildRouter(Svc, new Svc(false), "echo.run", "run", { idempotencyStore: storeB })
  const msg = (uuid: string, order = 12) => ({ method: "echo.run", uuid, params: { order }, meta: { idempotencyKey: "shared" } })
  const first = a(msg("first"))
  await Promise.race([started.promise, first.then(() => assert.fail("leader returned before entering the handler"))])
  try {
    const pending = await b(msg("second"))
    assert.equal(pending.params.error?.code, ErrorCode.SERVICE_UNAVAILABLE)
    assert.equal(pending.params.error?.details?.retryable, true)
    const conflict = await b(msg("conflict", 13))
    assert.equal(conflict.params.error?.code, ErrorCode.IDEMPOTENCY_KEY_CONFLICT)
    assert.equal(calls, 1)
  } finally {
    finish.resolve()
  }
  const result = await first
  assert.deepEqual((await b(msg("retry"))).params.result, result.params.result)
  assert.equal(calls, 1)
})

test("signal-router namespaces shared-store reservations by the target service", async () => {
  const store = new RedisIdempotencyStore<MessageResponse>({ client: fakeRedis() })
  class Svc {
    constructor(private readonly value: number) {}
    run() {
      return this.value
    }
  }
  const a = buildRouter(Svc, new Svc(1), "echo.run", "run", { idempotencyStore: store, serviceName: "target-a" })
  const b = buildRouter(Svc, new Svc(2), "echo.run", "run", { idempotencyStore: store, serviceName: "target-b" })
  const msg = { method: "echo.run", uuid: "id", params: {}, meta: { idempotencyKey: "key" } }
  assert.equal((await a(msg)).params.result, 1)
  assert.equal((await b(msg)).params.result, 2)
})

test("signal-router: one key reused for a different payload is rejected, not replayed", async () => {
  let calls = 0
  class Svc {
    async run(p: any) {
      calls++
      return { charged: p.amount }
    }
  }
  const store = new RedisIdempotencyStore<any>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const handle = buildRouter(Svc, new Svc(), "pay.charge", "run", { idempotencyStore: store })

  const first = await handle({ method: "pay.charge", params: { amount: 10 }, uuid: "u1", meta: { idempotencyKey: "pay-1" } })
  assert.deepEqual(first.params.result, { charged: 10 })

  const conflicting = await handle({ method: "pay.charge", params: { amount: 5000 }, uuid: "u2", meta: { idempotencyKey: "pay-1" } })
  assert.equal(conflicting.params.result, "error")
  assert.equal(conflicting.params.error?.code, ErrorCode.IDEMPOTENCY_KEY_CONFLICT)
  assert.equal(calls, 1, "returning the 10-charge for a 5000-charge request would be worse than an error")
})

test("signal-router: without a caller-supplied key, differing payloads never conflict", async () => {
  let calls = 0
  class Svc {
    async run(p: any) {
      calls++
      return p
    }
  }
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run")

  // Without a key, the router skips fingerprinting and deduplication.
  const a = await handle({ method: "echo.run", params: { n: 1 }, uuid: "u1", meta: {} })
  const b = await handle({ method: "echo.run", params: { n: 2 }, uuid: "u2", meta: {} })
  assert.deepEqual(a.params.result, { n: 1 })
  assert.deepEqual(b.params.result, { n: 2 })
  assert.equal(calls, 2)
})

test("signal-router: idempotency stays off by default (no lease without an explicit key/store)", async () => {
  let calls = 0
  class Svc {
    async run() {
      calls++
      return calls
    }
  }
  // No idempotency options at all: a redelivered envelope uuid must re-execute
  // instead of leasing a per-request key that can never dedup (each send mints
  // a fresh uuid).
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run")
  await handle({ method: "echo.run", params: {}, uuid: "same-uuid", meta: {} })
  await handle({ method: "echo.run", params: {}, uuid: "same-uuid", meta: {} })
  assert.equal(calls, 2)
})

test("signal-router: distinct idempotency keys do NOT dedup", async () => {
  let calls = 0
  class Svc {
    async run() {
      calls++
      return calls
    }
  }
  const store = new RedisIdempotencyStore<MessageResponse>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run", { idempotencyStore: store })
  await handle({ method: "echo.run", params: {}, uuid: "a", meta: { idempotencyKey: "k-a" } })
  await handle({ method: "echo.run", params: {}, uuid: "b", meta: { idempotencyKey: "k-b" } })
  assert.equal(calls, 2)
})

test("client retry dedups server-side through the auto-generated wire key (response loss)", async () => {
  // The default client stamps meta.idempotencyKey (auto uuidv7, stable across
  // retry attempts), so the server lease is load-bearing on the normal path:
  // a response lost after execution must not re-run the handler.
  let handlerCalls = 0
  class Svc {
    async run(p: any) {
      handlerCalls++
      return { n: handlerCalls, p }
    }
  }
  const store = new RedisIdempotencyStore<MessageResponse>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run", { idempotencyStore: store })

  const rt = new ClientRuntime(
    { codec: new JsonCodec(), devtools: false, serviceName: "caller", retry: { maxAttempts: 2, baseMs: 1, maxMs: 2, jitter: false } } as any,
    { transport: "test" }
  )
  let sendAttempts = 0
  const result = await rt.query<{ n: number; p: unknown }>({
    serviceName: "router",
    method: "echo.run",
    params: { x: 1 },
    send: async (request) => {
      sendAttempts++
      const res = await handle({ method: "echo.run", params: { x: 1 }, uuid: request.uuid, meta: request.meta })
      if (sendAttempts === 1) {
        // The handler already ran; simulate the response being lost in transit.
        throw new MessagingError(ErrorCode.TIMEOUT, { message: "response lost", retryable: true })
      }
      return res
    }
  })
  assert.deepEqual(result, { n: 1, p: { x: 1 } }, "the retry got the committed response, not a re-execution")
  assert.equal(handlerCalls, 1)
  assert.equal(sendAttempts, 2, "the retry ran against the same stable wire idempotency key")
})

test("signal-router: audit log records one redacted entry per request", async () => {
  const sink = new InMemoryAuditSink()
  const auditLog = new AuditLog({ enabled: true, sink })
  class Svc {
    async run() {
      return "ok"
    }
  }
  const handle = buildRouter(Svc, new Svc(), "echo.run", "run", { auditLog })

  await handle({ method: "echo.run", params: { a: 1 }, uuid: "a1", meta: { service: "caller" } })
  // Audit writes are fire-and-forget — let the microtask settle.
  await new Promise((r) => setImmediate(r))

  const entries = sink.list()
  assert.equal(entries.length, 1)
  assert.equal(entries[0].method, "echo.run")
  assert.equal(entries[0].outcome, "ok")
  assert.equal(entries[0].caller, "caller")
})
