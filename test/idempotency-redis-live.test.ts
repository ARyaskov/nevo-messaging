import { test } from "node:test"
import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { randomUUID } from "node:crypto"
import { setTimeout as sleep } from "node:timers/promises"
import { promisify } from "node:util"
import { RedisIdempotencyStore, type IdempotencyRedisLike } from "../src/common/idempotency-store"

const socket = process.env["NEVO_TEST_REDIS_SOCKET"]
const container = process.env["NEVO_TEST_REDIS_CONTAINER"]
const run = promisify(execFile)

test("Redis expiry fences stale idempotency publishers and releases", { skip: !socket && !container, timeout: 15_000 }, async () => {
  const command = async <T>(...args: string[]): Promise<T> => {
    const { stdout } = container
      ? await run("docker", ["exec", container, "redis-cli", "--json", ...args])
      : await run("redis-cli", ["--json", "-s", socket!, ...args])
    return JSON.parse(stdout) as T
  }

  const client: IdempotencyRedisLike = {
    get: (key) => command("GET", key),
    set: (key, value, opts) => command("SET", key, value, "PX", String(opts.ttlMs), ...(opts.ifNotExists ? ["NX"] : [])),
    eval: (script, { keys, arguments: args }) => command("EVAL", script, String(keys.length), ...keys, ...args),
    del: (key) => command("DEL", key)
  }
  const key = randomUUID()
  const stale = new RedisIdempotencyStore<bigint>({ client, claimTtlMs: 75 })
  const current = new RedisIdempotencyStore<bigint>({ client })
  try {
    const first = await stale.claim(key)
    assert.ok(first.token)
    await sleep(100)
    const successor = await current.claim(key, { fingerprint: "successor" })
    assert.ok(successor.token)
    assert.equal(await stale.commitClaim(key, first.token, 1n), false)
    assert.equal(await stale.releaseClaim(key, first.token), false)
    assert.equal((await stale.claim(key)).fingerprint, "successor")
    assert.equal(await current.commitClaim(key, successor.token, 2n), true)
    assert.equal(await stale.get(key), 2n)

    await current.delete(key)
    const newClaim = await current.claim(key)
    assert.ok(newClaim.token)
    assert.equal(await current.releaseClaim(key, newClaim.token), true)
    const cleanReader = new RedisIdempotencyStore<bigint>({ client })
    assert.equal((await cleanReader.claim(key)).acquired, true)
  } finally {
    await current.delete(key)
  }
})
