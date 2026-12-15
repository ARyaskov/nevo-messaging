import "reflect-metadata"
import assert from "node:assert/strict"
import * as http2 from "node:http2"
import type { AddressInfo } from "node:net"
import { once } from "node:events"
import { setImmediate as tick, setTimeout as sleep } from "node:timers/promises"
import { test, type TestContext } from "node:test"
import type { NatsConnection } from "@nats-io/nats-core"
import { JsonCodec } from "../src/common/codec"
import { bindSignalRouterForTesting } from "../src/signal-router.utils"
import { NevoHttp2Client } from "../src/transports/http2/nevo-http2.client"
import { NatsSignalRouter } from "../src/transports/nats/nats.signal-router.decorator"
import { NevoNatsClient } from "../src/transports/nats/nevo-nats.client"
import { NevoWsClient } from "../src/transports/websocket/nevo-ws.client"

function useWebSockets(t: TestContext) {
  const sockets: TestSocket[] = []
  class TestSocket extends EventTarget {
    readyState = 0
    frames: Uint8Array[] = []
    constructor() {
      super()
      sockets.push(this)
      queueMicrotask(() => {
        if (this.readyState !== 0) return
        this.readyState = 1
        this.dispatchEvent(new Event("open"))
      })
    }
    close(): void {
      this.readyState = 3
      this.dispatchEvent(new Event("close"))
    }
    send(data: Uint8Array): void {
      assert.equal(this.readyState, 1, "the client sent to a closed socket")
      this.frames.push(data)
    }
  }

  const webSocket = Object.getOwnPropertyDescriptor(globalThis, "WebSocket")!
  Object.defineProperty(globalThis, "WebSocket", { ...webSocket, value: TestSocket })
  t.after(() => Object.defineProperty(globalThis, "WebSocket", webSocket))
  t.mock.timers.enable({ apis: ["setTimeout"] })
  t.after(() => t.mock.timers.reset())
  return sockets
}

test("WebSocket close cancels scheduled reconnects and rejects new subscriptions", async (t) => {
  const sockets = useWebSockets(t)
  const client = new NevoWsClient({ svc: "ws://stub" }, { codec: new JsonCodec(), reconnectIntervalMs: 100 })
  t.after(() => client.close())

  await client.emit("svc", "ping", {})
  sockets[0].close()
  await client.close()
  t.mock.timers.tick(100)
  await assert.rejects(
    client.subscribe("svc", "ping", undefined, () => {}),
    /closing/
  )
  assert.equal(sockets.length, 1)
})

test("WebSocket demand reconnect cancels the old timer and isolates old socket events", async (t) => {
  const sockets = useWebSockets(t)
  const codec = new JsonCodec()
  const client = new NevoWsClient({ svc: "ws://stub" }, { codec, reconnectIntervalMs: 100, retry: { enabled: false } })
  t.after(() => client.close(0))

  await client.emit("svc", "ping", {})
  sockets[0].close()
  const pending = client.query("svc", "ping", {})
  await tick()
  const current = sockets[1]
  assert.ok(current)
  const request = codec.decode<{ uuid: string; method: string }>(current.frames[0])
  t.mock.timers.tick(100)
  assert.equal(sockets.length, 2)
  sockets[0].dispatchEvent(new Event("close"))
  current.dispatchEvent(new MessageEvent("message", { data: codec.encode({ ...request, params: { result: "pong" } }) }))
  assert.equal(await pending, "pong")
})

test("HTTP/2 closing waits for an accepted request that still needs a session", { timeout: 5000 }, async (t) => {
  const codec = new JsonCodec()
  const arrived = Promise.withResolvers<http2.ServerHttp2Stream>()
  const remoteClosed = Promise.withResolvers<void>()
  const server = http2.createServer()
  const sessions = new Set<http2.ServerHttp2Session>()
  server.on("session", (session: http2.ServerHttp2Session) => {
    sessions.add(session)
    session.once("close", () => {
      sessions.delete(session)
      remoteClosed.resolve()
    })
  })
  server.on("stream", (stream: http2.ServerHttp2Stream) => {
    stream.on("error", () => {})
    stream.resume()
    stream.once("end", () => arrived.resolve(stream))
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(async () => {
    for (const session of sessions) session.destroy()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  })

  const client = new NevoHttp2Client({ svc: `http://127.0.0.1:${(server.address() as AddressInfo).port}` }, { codec })
  const reply = client.query("svc", "ping", {})
  const closed: number[] = []
  const closing1 = client.close().then(() => closed.push(1))
  const closing2 = client.close().then(() => closed.push(2))
  const stream = await arrived.promise
  assert.deepEqual(closed, [])
  stream.respond({ ":status": 200, "content-type": codec.contentType })
  stream.end(codec.encode({ params: { result: "pong" } }))
  assert.equal(await reply, "pong")
  await Promise.all([closing1, closing2])
  await Promise.race([
    remoteClosed.promise,
    sleep(700, undefined, { ref: false }).then(() => {
      throw new Error("HTTP/2 session did not close")
    })
  ])
  assert.deepEqual(closed, [1, 2])
})

test("NATS client and router finish active and buffered work before draining a shared connection", { timeout: 5000 }, async () => {
  class Service {}
  class Controller {
    onModuleDestroy() {
      events.push("router destroyed")
    }
  }
  const codec = new JsonCodec()
  const entered = Promise.withResolvers<void>()
  const released = Promise.withResolvers<void>()
  const events: string[] = []
  const broker = {
    isClosed: () => false,
    async *status() {},
    subscribe(subject: string) {
      const unsubscribed = Promise.withResolvers<void>()
      return {
        async *[Symbol.asyncIterator]() {
          if (subject.endsWith(".scatter")) return
          yield { data: codec.encode(1), reply: "first-reply" }
          yield { data: codec.encode(2), reply: "second-reply" }
          await unsubscribed.promise
        },
        async drain() {
          unsubscribed.resolve()
        },
        unsubscribe() {
          unsubscribed.resolve()
        }
      }
    },
    publish(reply: string) {
      events.push(reply)
    },
    async drain() {
      events.push("connection drained")
    }
  } as unknown as NatsConnection

  const client = new NevoNatsClient([], { codec, devtools: false }, broker)
  NatsSignalRouter(Service, { codec })(Controller)
  bindSignalRouterForTesting(Controller)
  const router = Object.assign(new Controller(), {
    __nevoNatsUniversalClient: client,
    async handleSignalMessage() {
      entered.resolve()
      await released.promise
      return { ok: true }
    }
  }) as Controller & { onModuleInit(): Promise<void> }
  await router.onModuleInit()
  await entered.promise

  const firstClose = client.close()
  const secondClose = client.close()
  const routerClosed = router.onModuleDestroy()
  try {
    await tick()
    assert.deepEqual(events, [])
  } finally {
    released.resolve()
    await Promise.all([firstClose, secondClose, routerClosed])
  }
  assert.deepEqual(events.slice(0, 2), ["first-reply", "second-reply"])
  assert.deepEqual(events.slice(2).sort(), ["connection drained", "router destroyed"])
})
