import { test } from "node:test"
import assert from "node:assert/strict"
import { NevoSocketClient } from "../src/transports/socket-io/nevo-socket.client"
import { LruIdempotencyCache } from "../src/common/idempotency"
import { ErrorCode } from "../src/common/error-code"

test("Socket.IO sends the object without invoking an unused byte encoder and caps binary data", async () => {
  const client = new NevoSocketClient(
    { svc: "http://localhost" },
    {
      codec: {
        name: "unused",
        contentType: "unused",
        encode() {
          throw new Error("unused")
        },
        decode() {
          throw new Error("unused")
        }
      },
      security: { maxPayloadBytes: 1024 },
      devtools: false
    }
  )
  let sends = 0
  ;(client as any).getSocket = () => ({
    timeout() {
      return this
    },
    emit(_event: string, msg: any, cb?: any) {
      sends++
      cb?.(null, { params: { result: msg.params } })
    }
  })
  assert.equal(await client.query("svc", "echo", "ok"), "ok")
  await client.emit("svc", "log", 1)
  await assert.rejects(client.query("svc", "echo", new ArrayBuffer(2000)), { code: ErrorCode.PAYLOAD_TOO_LARGE })
  assert.equal(sends, 2)
  await client.close()
})

test("LRU detaches pooled slices without mutating a frozen result", () => {
  const cache = new LruIdempotencyCache<any>()
  const clean = Object.freeze({ a: 1, b: "two" })
  const bytes = Buffer.alloc(48, 5).subarray(3, 7)
  const dto = Object.freeze({ clean, bytes })
  cache.set("a", dto)
  const saved = cache.get("a")
  assert.equal(saved.clean, clean)
  assert.notEqual(saved.bytes.buffer, bytes.buffer)
  bytes.fill(0)
  assert.equal(saved.bytes[0], 5)
})

test("parallel async encoding detaches reusable custom codec output before yielding", async () => {
  const { ClientRuntime } = await import("../src/common/client-runtime")
  const bytes = new Uint8Array(1)
  const runtime = new ClientRuntime(
    {
      compression: { enabled: true, threshold: 20 },
      codec: {
        name: "scratch",
        contentType: "unused",
        encode(v: any) {
          bytes[0] = v.params
          return bytes
        },
        decode() {
          throw new Error("unused")
        }
      }
    },
    { transport: "custom" }
  )
  const requests = await Promise.all([1, 2].map((n) => runtime.encodeAsync("m", n, "emit")))
  assert.deepEqual(
    requests.map((r) => r.payload[0]),
    [1, 2]
  )
})
