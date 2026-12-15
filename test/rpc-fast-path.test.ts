import { test } from "node:test"
import assert from "node:assert/strict"
import { ClientRuntime } from "../src/common/client-runtime"
import { LruIdempotencyCache } from "../src/common/idempotency"
import { HttpSignalRouter } from "../src/transports/http/http.signal-router.decorator"
import { addSignalMetadata } from "../src/signal.decorator"
import { bindSignalRouterForTesting } from "../src/signal-router.utils"

test("off and explicit modes avoid automatic keys and retries without a key", async () => {
  const rt = new ClientRuntime({ devtools: false, retry: { maxAttempts: 3 } }, { transport: "test" })
  for (const mode of ["explicit", "off"] as const) {
    let calls = 0
    const opts = { idempotencyMode: mode, idempotencyKey: mode === "off" ? "ignored" : undefined }
    const spec = { serviceName: "catalog", method: "read", params: {}, opts }
    await assert.rejects(
      rt.query({
        ...spec,
        send: async (req) => {
          calls++
          assert.equal(req.meta.idempotencyKey, undefined)
          throw new Error("timeout")
        }
      }),
      /timeout/
    )
    assert.equal(calls, 1)
    await rt.emit({ ...spec, send: async (req) => assert.equal(req.meta.idempotencyKey, undefined) })
  }
})

test("disabled server dedup does not even serialize the input for a fingerprint", async () => {
  for (const enabled of [true, false]) {
    class Service {
      read() {
        return 1
      }
    }
    class Controller {
      service = new Service()
    }
    addSignalMetadata(Controller, "read", "read", undefined, undefined, { idempotency: !enabled })
    HttpSignalRouter(Service)(Controller)
    bindSignalRouterForTesting(Controller, { idempotency: { enabled }, devtools: false })
    let reads = 0
    const params = {
      toJSON() {
        reads++
        return {}
      }
    }
    const response = await (new Controller() as any).handleSignalMessage({ method: "read", uuid: "a", params, meta: { idempotencyKey: "a" } })
    assert.equal(response.params.result, 1)
    assert.equal(reads, 0)
  }
})

test("LRU byte budget covers replacement, oversized entries and clear", () => {
  const cache = new LruIdempotencyCache<string>({ maxBytes: 32 })
  cache.set("a", "aa")
  cache.set("b", "bb")
  cache.set("a", "a".repeat(25))
  assert.equal(cache.has("b"), false)
  assert.equal(cache.has("a"), true)
  cache.set("a", "x".repeat(80))
  assert.equal(cache.size(), 0)
  cache.set("c", "x")
  cache.clear()
  cache.set("d", "y".repeat(25))
  assert.equal(cache.has("d"), true)
})
