import assert from "node:assert/strict"
import { once } from "node:events"
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from "node:http"
import { createServer as createHttp2Server, type Http2ServerRequest, type Http2ServerResponse } from "node:http2"
import type { AddressInfo } from "node:net"
import { JsonCodec, MessagePackCodec, type Codec } from "../../src/common/codec"
import { maybeCompressAsync, maybeDecompressAsync, resolveCompressionOptions } from "../../src/common/compression"
import { configureCompressionWorker, shutdownCompressionWorker } from "../../src/common/compression-worker"
import { Inbox } from "../../src/common/inbox"
import type { MessageRequest } from "../../src/common/types"
import { NevoHttpClient } from "../../src/transports/http/nevo-http.client"
import { NevoHttp2Client } from "../../src/transports/http2/nevo-http2.client"
import type { Workload } from "./measure"

export interface BenchMessage {
  id: number
  body: string
}

export function makePayload(size: number): string {
  const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-."
  let seed = 0x548017f4
  let pattern = ""
  for (let index = 0; index < Math.min(8_192, size); index++) {
    seed ^= seed << 13
    seed ^= seed >>> 17
    seed ^= seed << 5
    pattern += alphabet[(seed >>> 0) % alphabet.length]
  }
  return pattern.repeat(Math.ceil(size / pattern.length)).slice(0, size)
}

export function verifyMessage(value: BenchMessage, index: number, body: string): void {
  assert.equal(value.id, index)
  // Avoid formatting a potentially large payload in assertion messages.
  assert.ok(value.body === body, "message payload did not round-trip")
}

export function codecWorkload(name: "json" | "messagepack", body: string): Workload {
  const codec: Codec = name === "json" ? new JsonCodec() : new MessagePackCodec()
  let encodedBytes = 0
  return {
    run(index) {
      const encoded = codec.encode({ id: index, body })
      encodedBytes = encoded.byteLength
      verifyMessage(codec.decode<BenchMessage>(encoded), index, body)
    },
    diagnostics: () => ({ encodedBytes })
  }
}

export function compressionWorkload(body: string, useWorkers: boolean): Workload {
  configureCompressionWorker({ enabled: useWorkers, threshold: 1 })
  const input = Buffer.from(body)
  const options = resolveCompressionOptions({ enabled: true, threshold: 1 })
  let compressedBytes = 0
  return {
    async run() {
      const repr = await maybeCompressAsync(input, options)
      compressedBytes = repr.data.byteLength
      assert.equal(repr.encoding, "gzip")
      const decoded = await maybeDecompressAsync(repr.data, repr.encoding, input.length)
      assert.ok(Buffer.from(decoded.buffer, decoded.byteOffset, decoded.byteLength).equals(input), "compression round-trip changed the payload")
    },
    diagnostics: () => ({ compressedBytes }),
    async close() {
      configureCompressionWorker({ enabled: false })
      await shutdownCompressionWorker()
    }
  }
}

export async function dedupWorkload(name: "inbox-hit" | "inbox-miss" | "inbox-concurrent", body: string): Promise<Workload> {
  const inbox = new Inbox()
  const resultFor = (index: number) => ({ id: index, body })
  if (name === "inbox-hit") {
    await inbox.dedupe("seed", async () => resultFor(-1))
    return {
      async run() {
        const value = await inbox.dedupe<BenchMessage>("seed", async () => assert.fail("repeat ran a cached handler"))
        verifyMessage(value, -1, body)
      }
    }
  }
  return {
    async run(index) {
      let calls = 0
      const handler = async () => {
        calls++
        return resultFor(index)
      }
      const first = inbox.dedupe(String(index), handler)
      const results = name === "inbox-concurrent" ? await Promise.all([first, inbox.dedupe(String(index), handler)]) : [await first]
      for (const result of results) verifyMessage(result, index, body)
      assert.equal(calls, 1, "inbox ran a duplicate handler")
    }
  }
}

export const RPC_OPTIONS = { retry: { enabled: false }, devtools: false, timeoutMs: 15_000 }

export async function httpWorkload(protocol: "http1" | "http2", body: string, concurrency: number): Promise<Workload> {
  const codec = new JsonCodec()
  const echo = async (req: IncomingMessage | Http2ServerRequest, res: ServerResponse | Http2ServerResponse) => {
    try {
      assert.equal(req.method, "POST")
      assert.equal(req.url, "/bench-events")
      const chunks: Buffer[] = []
      for await (const chunk of req) chunks.push(chunk)
      const request = codec.decode<MessageRequest>(Buffer.concat(chunks))
      const reply = codec.encode({ uuid: request.uuid, method: request.method, params: { result: request.params } })
      res.statusCode = 200
      res.setHeader("content-type", codec.contentType)
      res.end(reply)
    } catch {
      res.statusCode = 500
      res.end()
    }
  }
  const server = protocol === "http1" ? createHttpServer(echo) : createHttp2Server(echo)
  let connections = 0
  let activeConnections = 0
  let peakConnections = 0
  server.on("connection", (socket) => {
    connections++
    peakConnections = Math.max(peakConnections, ++activeConnections)
    socket.once("close", () => activeConnections--)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const { port } = server.address() as AddressInfo
  const urls = { bench: `http://127.0.0.1:${port}` }
  const client =
    protocol === "http1"
      ? new NevoHttpClient(urls, { ...RPC_OPTIONS, codec, maxSockets: concurrency })
      : new NevoHttp2Client(urls, { ...RPC_OPTIONS, codec })
  return {
    async run(index) {
      const response = await client.query<BenchMessage>("bench", "echo", { id: index, body })
      verifyMessage(response, index, body)
    },
    diagnostics: () => ({ connections, peakConnections }),
    async close() {
      await client.close()
      await new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())))
    }
  }
}
