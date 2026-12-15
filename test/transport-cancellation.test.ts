import assert from "node:assert/strict"
import { once } from "node:events"
import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"
import { setImmediate as tick } from "node:timers/promises"
import { test } from "node:test"
import { JsonCodec } from "../src/common/codec"
import { ErrorCode } from "../src/common/error-code"
import { MessagingError } from "../src/common/errors"
import { NevoHttp2Client } from "../src/transports/http2/nevo-http2.client"
import { NevoWsClient } from "../src/transports/websocket/nevo-ws.client"

const isCancelled = (error: unknown) => error instanceof MessagingError && error.code === ErrorCode.CANCELLED

test("WebSocket cancels connection waits and pending replies while other calls keep the shared socket", { timeout: 5000 }, async (t) => {
  const codec = new JsonCodec()
  const created = Promise.withResolvers<FakeSocket>()
  class FakeSocket extends EventTarget {
    readyState = 0
    requests: Array<{ uuid: string; method: string; meta: unknown }> = []

    constructor() {
      super()
      created.resolve(this)
    }

    open(): void {
      this.readyState = 1
      this.dispatchEvent(new Event("open"))
    }

    send(bytes: Uint8Array): void {
      this.requests.push(codec.decode(bytes))
    }

    respond(request: FakeSocket["requests"][number]): void {
      this.dispatchEvent(new MessageEvent("message", { data: codec.encode({ ...request, params: { result: "pong" } }) }))
    }

    close(): void {
      this.readyState = 3
      this.dispatchEvent(new Event("close"))
    }
  }
  const original = globalThis.WebSocket
  Object.defineProperty(globalThis, "WebSocket", { configurable: true, writable: true, value: FakeSocket })
  t.after(() => {
    globalThis.WebSocket = original
  })

  const client = new NevoWsClient({ svc: "ws://test" }, { codec, devtools: false, retry: { enabled: false } })
  t.after(() => client.close(1))
  const connectAbort = new AbortController()
  const waiting = client.query("svc", "ping", {}, { signal: connectAbort.signal })
  const socket = await created.promise
  connectAbort.abort()
  await assert.rejects(waiting, isCancelled)

  socket.open()
  let unexpectedDelivery = false
  await client.subscribe("svc", "ping", undefined, () => {
    unexpectedDelivery = true
  })
  assert.deepEqual(
    socket.requests.map((request) => request.method.split("@")[0]),
    ["__subscribe"]
  )

  const replyAbort = new AbortController()
  const aborted = client.query("svc", "ping", {}, { signal: replyAbort.signal })
  const sibling = client.query("svc", "ping", {})
  await tick()
  assert.equal(socket.requests.length, 3)
  replyAbort.abort()
  await assert.rejects(aborted, isCancelled)
  socket.respond(socket.requests[1])
  socket.respond(socket.requests[2])
  assert.equal(await sibling, "pong")
  assert.equal(unexpectedDelivery, false)
})

test("HTTP/2 resets the cancelled stream and keeps the shared session available", { timeout: 5000 }, async (t) => {
  const codec = new JsonCodec()
  const entered = Promise.withResolvers<void>()
  const reset = Promise.withResolvers<number>()
  const server = http2.createServer()
  const serverSessions = new Set<http2.ServerHttp2Session>()
  let calls = 0

  server.on("session", (session: http2.ServerHttp2Session) => {
    serverSessions.add(session)
    session.once("close", () => serverSessions.delete(session))
  })
  server.on("stream", (stream: http2.ServerHttp2Stream) => {
    stream.on("error", () => {})
    stream.resume()
    if (++calls === 1) {
      stream.once("close", () => reset.resolve(stream.rstCode))
      entered.resolve()
    } else {
      stream.respond({ ":status": 200, "content-type": codec.contentType })
      stream.end(codec.encode({ params: { result: "pong" } }))
    }
  })

  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(async () => {
    for (const session of serverSessions) session.destroy()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  })
  const client = new NevoHttp2Client({ svc: `http://127.0.0.1:${(server.address() as AddressInfo).port}` }, { codec, devtools: false })
  t.after(() => client.close(1))

  const controller = new AbortController()
  const first = client.query("svc", "ping", {}, { signal: controller.signal })
  await entered.promise
  controller.abort()
  await assert.rejects(first, isCancelled)
  assert.equal(await reset.promise, http2.constants.NGHTTP2_CANCEL)
  assert.equal(await client.query("svc", "ping", {}), "pong")
  assert.equal(serverSessions.size, 1)
})
