import * as http2 from "node:http2"
import {
  DEFAULT_EVENTS_SUFFIX,
  MessagingError,
  TimeoutError,
  ErrorCode,
  Codec,
  JsonCodec,
  MessagePackCodec,
  TransportClientOptions,
  ClientRuntime,
  type ClientCallOptions,
  type EncodedRequest,
  httpStatusToError,
  normalizeServiceName
} from "../../common"

export interface NevoHttp2ClientOptions extends TransportClientOptions {
  timeoutMs?: number
}

type SessionEntry = { session: http2.ClientHttp2Session; url: URL }

export class NevoHttp2Client {
  private readonly runtime: ClientRuntime
  private readonly serviceUrls: Map<string, string>
  private readonly sessions = new Map<string, SessionEntry>()
  private readonly openSessions = new Set<http2.ClientHttp2Session>()
  private closed = false
  private closePromise?: Promise<void>

  constructor(serviceUrls: Record<string, string>, options?: NevoHttp2ClientOptions) {
    this.serviceUrls = new Map(Object.entries(serviceUrls).map(([k, v]) => [k.toLowerCase(), v]))
    this.runtime = new ClientRuntime(options, { transport: "http2", fallbackCodec: tryMsgpackOrJson })
  }

  getInstanceId(): string {
    return this.runtime.instanceId
  }

  private async getSession(serviceName: string): Promise<SessionEntry> {
    if (this.closed) throw new MessagingError(ErrorCode.CONNECTION_LOST, { message: "HTTP/2 client is closed" })
    const normalized = normalizeServiceName(serviceName)
    const url = this.serviceUrls.get(normalized)
    if (!url) {
      throw new MessagingError(ErrorCode.SERVICE_NOT_FOUND, {
        message: `Service "${serviceName}" is not registered`,
        availableServices: this.serviceUrls.keys().toArray()
      })
    }
    const existing = this.sessions.get(normalized)
    if (existing && !existing.session.destroyed && !existing.session.closed) return existing
    const u = new URL(url)
    const session = http2.connect(u.origin)
    const entry: SessionEntry = { session, url: u }
    this.sessions.set(normalized, entry)
    this.openSessions.add(session)
    session.once("close", () => {
      this.openSessions.delete(session)
      if (this.sessions.get(normalized) === entry) this.sessions.delete(normalized)
    })
    session.on("error", (err) => {
      this.runtime.logger.warn({ event: "http2.session.error", err: err.message })
    })
    return entry
  }

  async query<T = unknown>(serviceName: string, method: string, params: unknown, opts?: ClientCallOptions): Promise<T> {
    const normalized = normalizeServiceName(serviceName)
    return this.runtime.query<T>({
      serviceName: normalized,
      method,
      params,
      opts,
      send: (request, _attempt, signal) => this.sendOverStream(normalized, serviceName, method, request, opts, signal)
    })
  }

  private async sendOverStream(
    normalized: string,
    serviceName: string,
    method: string,
    request: EncodedRequest,
    opts?: ClientCallOptions,
    signal?: AbortSignal
  ): Promise<unknown> {
    const cancelled = () => new MessagingError(ErrorCode.CANCELLED, { message: `HTTP/2 request to ${serviceName}.${method} was cancelled` })
    if (signal?.aborted) throw cancelled()
    const entry = await this.getSession(serviceName)
    if (signal?.aborted) throw cancelled()
    const timeout = opts?.attemptTimeoutMs ?? opts?.timeoutMs ?? this.runtime.timeoutMs
    const path = `${entry.url.pathname.replace(/\/+$/, "")}/${normalized}${DEFAULT_EVENTS_SUFFIX}`
    const headers: http2.OutgoingHttpHeaders = {
      ":method": "POST",
      ":path": path,
      "content-type": this.runtime.codec.contentType,
      "content-length": String(request.payload.byteLength),
      accept: this.runtime.codec.contentType
    }
    if (request.encoding !== "identity") headers["content-encoding"] = request.encoding

    const { promise, resolve, reject } = Promise.withResolvers<unknown>()
    const stream = entry.session.request(headers)
    const chunks: Buffer[] = []
    let received = 0
    let respEncoding: string | undefined
    let status = 0
    let ended = false
    let settled = false

    const finish = (error?: unknown, value?: unknown) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      signal?.removeEventListener("abort", abort)
      chunks.length = 0
      if (error !== undefined) reject(error)
      else resolve(value)
    }
    const cancelStream = (error: unknown) => {
      finish(error)
      if (!stream.closed && !stream.destroyed) stream.close(http2.constants.NGHTTP2_CANCEL)
    }
    const abort = () => cancelStream(cancelled())
    const timer = setTimeout(() => cancelStream(new TimeoutError(serviceName, method, timeout)), timeout)
    signal?.addEventListener("abort", abort, { once: true })

    stream.on("response", (h) => {
      if (settled) return
      status = Number(h[":status"]) || 0
      const declared = Number(h["content-length"])
      if (Number.isFinite(declared) && declared > this.runtime.maxPayloadBytes) {
        cancelStream(
          new MessagingError(ErrorCode.PAYLOAD_TOO_LARGE, {
            message: `Response content-length ${declared}B exceeds ${this.runtime.maxPayloadBytes}B`,
            size: declared,
            limit: this.runtime.maxPayloadBytes
          })
        )
        return
      }
      const v = h["content-encoding"]
      respEncoding = typeof v === "string" ? v : Array.isArray(v) ? v[0] : undefined
    })
    stream.on("data", (c: Buffer) => {
      if (settled) return
      received += c.length
      if (received > this.runtime.maxPayloadBytes) {
        cancelStream(
          new MessagingError(ErrorCode.PAYLOAD_TOO_LARGE, {
            message: `Response body exceeds ${this.runtime.maxPayloadBytes}B`,
            limit: this.runtime.maxPayloadBytes
          })
        )
        return
      }
      chunks.push(c)
    })
    stream.on("end", () => {
      ended = true
      if (settled) return
      void (async () => {
        try {
          const body = Buffer.concat(chunks, received)
          chunks.length = 0
          const envelope = body.byteLength === 0 ? undefined : await this.runtime.decodeAsync(body, respEncoding)
          if (status >= 400 && !(envelope as any)?.params?.error) {
            finish(httpStatusToError(status, serviceName))
            return
          }
          finish(undefined, envelope)
        } catch (err: any) {
          if (status >= 400) {
            finish(httpStatusToError(status, serviceName))
            return
          }
          finish(err instanceof MessagingError ? err : new MessagingError(ErrorCode.PARSE_ERROR, { message: err?.message ?? "decode failed" }))
        }
      })()
    })
    stream.on("error", (err: unknown) => {
      finish(
        err instanceof MessagingError
          ? err
          : new MessagingError(ErrorCode.CONNECTION_LOST, { message: (err as Error)?.message ?? "stream error" }, serviceName)
      )
    })
    stream.on("close", () => {
      if (!ended) finish(new MessagingError(ErrorCode.CONNECTION_LOST, { message: "HTTP/2 stream closed before the reply ended" }, serviceName))
    })
    try {
      stream.end(request.payload)
    } catch (error) {
      cancelStream(error)
    }
    return promise
  }

  getAvailableServices(): string[] {
    return this.serviceUrls.keys().toArray()
  }

  close(timeoutMs = 30_000): Promise<void> {
    return (this.closePromise ??= this.finishClose(timeoutMs))
  }

  private async finishClose(timeoutMs: number): Promise<void> {
    await this.runtime.close(timeoutMs)
    this.closed = true
    // The runtime has drained or reached the shutdown deadline. Destroy every
    // session, including a superseded session still draining after GOAWAY.
    for (const session of this.openSessions) session.destroy()
    this.openSessions.clear()
    this.sessions.clear()
  }
}

function tryMsgpackOrJson(): Codec {
  try {
    const c = new MessagePackCodec()
    c.encode({ probe: 1 })
    return c
  } catch {
    return new JsonCodec()
  }
}
