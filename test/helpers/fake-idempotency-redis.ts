import type { IdempotencyRedisLike } from "../../src/common/idempotency-store"

export function redisClaimEval(storage: Map<string, string>): NonNullable<IdempotencyRedisLike["eval"]> {
  return async (script, { keys: [key], arguments: [token, value] }) => {
    if (storage.get(key) !== token) return 0
    if (script.includes('redis.call("SET"')) {
      storage.set(key, value)
      return 1
    }
    if (script.includes('redis.call("DEL"')) return storage.delete(key) ? 1 : 0
    throw new Error("Unexpected Redis script")
  }
}

export function fakeIdempotencyRedis() {
  const storage = new Map<string, string>()
  let getCalls = 0
  const client = {
    storage,
    get getCalls() {
      return getCalls
    },
    async get(key) {
      getCalls++
      return storage.get(key) ?? null
    },
    async set(key, value, opts) {
      if (opts.ifNotExists && storage.has(key)) return null
      storage.set(key, value)
      return "OK"
    },
    async del(key) {
      return storage.delete(key) ? 1 : 0
    },
    eval: redisClaimEval(storage)
  } satisfies IdempotencyRedisLike & { storage: Map<string, string>; readonly getCalls: number }
  return client
}
