import { test } from "node:test"
import assert from "node:assert/strict"
import { RedisIdempotencyStore, type IdempotencyRedisLike } from "../src/common/idempotency-store"
import { fakeIdempotencyRedis as fakeRedis, redisClaimEval } from "./helpers/fake-idempotency-redis"

test("RedisIdempotencyStore set + get round-trips through fake redis", async () => {
  const redis = fakeRedis()
  const store = new RedisIdempotencyStore<{ ok: boolean }>({ client: redis, enabled: true, ttlMs: 1_000 })
  assert.equal(await store.has("k1"), false)
  await store.set("k1", { ok: true })
  assert.equal(await store.has("k1"), true)
  assert.deepEqual(await store.get("k1"), { ok: true })
})

test("RedisIdempotencyStore L1 caches reads after first hit", async () => {
  const redis = fakeRedis() as any
  const store = new RedisIdempotencyStore<number>({ client: redis, enabled: true, ttlMs: 60_000 })
  await store.set("hot", 7)
  const before = redis.getCalls
  await store.get("hot") // L1 absorbs after `set`
  await store.get("hot")
  await store.get("hot")
  // No additional redis.get calls past the L1 warm-up.
  assert.ok(redis.getCalls - before <= 1)
})

test("RedisIdempotencyStore disabled returns nothing", async () => {
  const store = new RedisIdempotencyStore({ client: fakeRedis(), enabled: false })
  await store.set("x", 1)
  assert.equal(await store.has("x"), false)
  assert.equal(await store.get("x"), undefined)
})

// ---------------------------------------------------------------------------
// Claim-before-execute
// ---------------------------------------------------------------------------

test("claim acquires once; second claim sees in-progress, then the committed result", async () => {
  const store = new RedisIdempotencyStore<{ n: number }>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const c1 = await store.claim("k")
  assert.equal(c1.acquired, true)
  assert.ok(c1.token)
  // While the sentinel is held: not acquired, and no real result yet.
  const c2 = await store.claim("k")
  assert.equal(c2.acquired, false)
  assert.equal(c2.existing, undefined)
  // The winner commits — overwriting its own sentinel.
  assert.equal(await store.commitClaim("k", c1.token, { n: 7 }), true)
  const c3 = await store.claim("k")
  assert.equal(c3.acquired, false)
  assert.deepEqual(c3.existing, { n: 7 })
})

test("an expired Redis owner cannot overwrite or delete a successor's claim", async () => {
  const client = fakeRedis()
  const stale = new RedisIdempotencyStore<bigint>({ client })
  const active = new RedisIdempotencyStore<bigint>({ client })
  const before = await stale.claim("k")
  assert.ok(before.token)
  client.storage.clear() // Simulate Redis expiring the reservation while the handler is still active.
  const after = await active.claim("k", { fingerprint: "replacement" })
  assert.ok(after.token)
  assert.equal(await stale.releaseClaim("k", before.token), false)
  assert.equal(await stale.commitClaim("k", before.token, 1n), false)
  assert.equal((await stale.claim("k")).fingerprint, "replacement")
  assert.equal(await active.commitClaim("k", after.token, 2n), true)
  assert.equal(await stale.get("k"), 2n)
})

test("awaitResult resolves once a peer commits the real result", async () => {
  const store = new RedisIdempotencyStore<number>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  const claim = await store.claim("k")
  const token = claim.token
  assert.ok(token)
  const waiter = store.awaitResult("k", { timeoutMs: 1_000, pollMs: 5 })
  setTimeout(() => {
    void store.commitClaim("k", token, 99)
  }, 20)
  assert.equal(await waiter, 99)
})

test("awaitResult returns undefined when no result appears before the deadline", async () => {
  const store = new RedisIdempotencyStore<number>({ client: fakeRedis(), enabled: true, ttlMs: 60_000 })
  await store.claim("k")
  assert.equal(await store.awaitResult("k", { timeoutMs: 40, pollMs: 5 }), undefined)
})

// ---------------------------------------------------------------------------
// Fail-open / fail-closed read-error policy
// ---------------------------------------------------------------------------

test("readErrorPolicy=closed rethrows on read failure; open treats it as a miss", async () => {
  const boom: IdempotencyRedisLike = {
    async get() {
      throw new Error("ECONNREFUSED")
    },
    async set() {
      return "OK"
    }
  }
  const closed = new RedisIdempotencyStore({ client: boom, enabled: true, readErrorPolicy: "closed" })
  await assert.rejects(() => Promise.resolve(closed.get("k")))
  const open = new RedisIdempotencyStore({ client: boom, enabled: true, readErrorPolicy: "open" })
  assert.equal(await open.get("k"), undefined)
})

test("readErrorPolicy=open claim falls open to acquired (execute) when the store is down", async () => {
  const boom: IdempotencyRedisLike = {
    async get() {
      return null
    },
    async set() {
      throw new Error("ECONNREFUSED")
    },
    eval: redisClaimEval(new Map())
  }
  const open = new RedisIdempotencyStore({ client: boom, enabled: true, readErrorPolicy: "open" })
  const c = await open.claim("k")
  assert.equal(c.acquired, true)
})

test("claim fails closed by default when the store is down", async () => {
  const boom: IdempotencyRedisLike = {
    async get() {
      return null
    },
    async set() {
      throw new Error("ECONNREFUSED")
    },
    eval: redisClaimEval(new Map())
  }
  // No explicit policy: a down store must not silently disable dedup by
  // handing { acquired: true } to every caller.
  const store = new RedisIdempotencyStore({ client: boom, enabled: true })
  await assert.rejects(() => store.claim("k"), /ECONNREFUSED/)
})

test("a Redis adapter without eval can cache reads but cannot acquire a reservation", async () => {
  const fake = fakeRedis()
  const client = { get: fake.get, set: fake.set }
  const store = new RedisIdempotencyStore({ client })
  await assert.rejects(() => store.claim("k"), /client\.eval is required/)
  assert.equal(fake.storage.size, 0)
})
