import { test } from "node:test"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { setTimeout as sleep } from "node:timers/promises"
import { EtcdIdempotencyStore } from "../src/common/idempotency-etcd"

const endpoint = process.env["NEVO_TEST_ETCD_URL"]

test("etcd expiry fences stale idempotency publishers and releases", { skip: !endpoint, timeout: 15_000 }, async () => {
  const { Etcd3 } = await import("etcd3")
  const client = new Etcd3({ hosts: endpoint! })
  const keyPrefix = `nevo-test/idem/${randomUUID()}/`
  const key = "order"
  const stale = new EtcdIdempotencyStore<bigint>({ client, keyPrefix, claimTtlMs: 1_000 })
  const current = new EtcdIdempotencyStore<bigint>({ client, keyPrefix })
  try {
    const first = await stale.claim(key, { fingerprint: "first" })
    assert.ok(first.token)
    const pending = await current.claim(key)
    assert.equal(pending.acquired, false)
    assert.equal(pending.fingerprint, "first")

    const expiryDeadline = performance.now() + 8_000
    while ((await client.get(keyPrefix + key).string()) !== null) {
      assert.ok(performance.now() < expiryDeadline, "etcd did not expire the reservation")
      await sleep(50)
    }

    const successor = await current.claim(key, { fingerprint: "successor" })
    assert.ok(successor.token)
    assert.equal(await stale.commitClaim(key, first.token, 1n), false)
    assert.equal(await stale.releaseClaim(key, first.token), false)
    assert.equal((await stale.claim(key)).fingerprint, "successor")
    assert.equal(await current.commitClaim(key, successor.token, 9007199254740993n), true)
    assert.equal(await stale.get(key), 9007199254740993n)

    const next = await current.claim("next")
    assert.ok(next.token)
    assert.equal(await current.releaseClaim("next", next.token), true)
    assert.equal(await client.get(keyPrefix + "next").string(), null)
  } finally {
    try {
      await client.delete().prefix(keyPrefix)
    } finally {
      client.close()
    }
  }
})
