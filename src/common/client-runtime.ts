import { randomUUID } from "node:crypto"
import type { IdempotencyMode, MessageMeta, MessageRequest, MessageType, TransportClientOptions } from "./types"
import { ErrorCode } from "./error-code"
import { MessagingError, TimeoutError } from "./errors"
import { getDefaultLogger, NevoLogger } from "./logger"
import { FastJsonStringifyCodec } from "./fast-json-codec"
import { Codec, getCodec, getDefaultCodec, JsonCodec, MessagePackCodec } from "./codec"
import { CircuitBreakerRegistry } from "./circuit-breaker"
import { resolveRetryOptions, withRetry, ResolvedRetryOptions } from "./retry"
import {
  resolveCompressionOptions,
  ResolvedCompressionOptions,
  maybeCompress,
  maybeCompressAsync,
  maybeDecompress,
  maybeDecompressAsync,
  shouldDecompressAsync,
  type CompressionEncoding
} from "./compression"
import { DEFAULT_MAX_PAYLOAD_BYTES, enforcePayloadLimit } from "./payload-limit"
import { createTracer, resolveTracer, NevoTracer } from "./tracing"
import { resolveMetrics, metricsEnabled, prepareLabels, NEVO_METRIC_NAMES, MetricsRegistry, methodLabel } from "./metrics"
import { GracefulShutdown } from "./graceful-shutdown"
import { LruIdempotencyCache, clientIdempotencyKey, payloadFingerprint } from "./idempotency"
import { idempotencyEnvelope, type IdempotencyEnvelope } from "./idempotency-store"
import { formatMethod, DEFAULT_METHOD_VERSION } from "./version"
import { getDevToolsBus, DevToolsBus, publishClientEvent } from "./devtools"
import { uuidv7 } from "./uuid"
import { applyResilience, InvocationBudget, type CompiledResilience } from "./resilience-runtime"
import { resolveOutboundChainId } from "./chain-context"

const EMPTY_PAYLOAD = new Uint8Array(0)

export interface ClientCallOptions {
  version?: string
  idempotencyMode?: IdempotencyMode
  idempotencyKey?: string
  headers?: Record<string, string>
  tenantId?: string
  timeoutMs?: number
  /** Total time including encoding, connection waits, retries and backoff. */
  deadlineMs?: number
  attemptTimeoutMs?: number
  maxAttempts?: number
  /** Cooperative cancellation: forwarded to the transport; aborting rejects with CANCELLED. */
  signal?: AbortSignal
}

export interface EncodedRequest {
  envelope: MessageRequest
  payload: Uint8Array
  uuid: string
  method: string
  meta: MessageMeta
  encoding: CompressionEncoding
}

/** The breaker wraps the whole retried operation, so one logical call records one outcome. */
export async function runClientPipeline<T>(
  circuitBreaker: CircuitBreakerRegistry,
  retryOptions: ResolvedRetryOptions,
  key: string,
  attempt: (attempt: number, signal?: AbortSignal) => Promise<T>,
  resilience?: CompiledResilience,
  signal?: AbortSignal
): Promise<T> {
  circuitBreaker.before(key)
  const budget = new InvocationBudget()
  try {
    const result = await withRetry(
      (retryAttempt) =>
        resilience
          ? applyResilience<T>({
              config: resilience,
              ctx: { key },
              invoke: (_attempt, sig) => attempt(retryAttempt, sig),
              budget,
              signal
            })
          : budget.run(() => attempt(retryAttempt, signal)),
      retryOptions,
      signal
    )
    circuitBreaker.onSuccess(key)
    return result
  } catch (err) {
    circuitBreaker.onFailure(key, err)
    throw err
  }
}

function cancellation(signal: AbortSignal): MessagingError {
  return signal.reason instanceof TimeoutError ? signal.reason : new MessagingError(ErrorCode.CANCELLED, { message: "Request cancelled" })
}
function assertActive(signal?: AbortSignal) {
  if (signal?.aborted) throw cancellation(signal)
}

function noop() {}

/** Bound even uncooperative connection waits. Timed-out work must check the signal before sending. */
function withTimeLimit<T>(
  limit: number | undefined,
  parent: AbortSignal | undefined,
  service: string,
  method: string,
  run: (signal: AbortSignal | undefined, check: () => void) => Promise<T>,
  startedAt?: number,
  checkParent?: () => void
): Promise<T> {
  if (!limit && !parent) return run(undefined, noop)
  checkParent?.()
  if (parent?.aborted) return Promise.reject(cancellation(parent))
  const clock = limit ? new AbortController() : undefined
  const signal = clock && parent ? AbortSignal.any([parent, clock.signal]) : (clock?.signal ?? parent!)
  const expiresAt = limit ? (startedAt ?? performance.now()) + limit : Infinity
  const expire = () => clock?.abort(new TimeoutError(service, method, limit!))
  // Synchronous work can postpone timer callbacks until after dispatch.
  const check = () => {
    checkParent?.()
    if (clock && performance.now() >= expiresAt) expire()
    assertActive(signal)
  }
  check()
  const { promise, reject } = Promise.withResolvers<never>()
  const abort = () => reject(cancellation(signal))
  signal.addEventListener("abort", abort, { once: true })
  const timer = clock ? setTimeout(expire, Math.ceil(expiresAt - performance.now())) : undefined
  const cleanup = () => {
    clearTimeout(timer)
    signal.removeEventListener("abort", abort)
  }
  try {
    return Promise.race([promise, run(signal, check)]).finally(cleanup)
  } catch (error) {
    cleanup()
    throw error
  }
}

export interface ClientRuntimeOptions {
  transport: string
  component?: string
  fallbackCodec?: () => Codec
  /** False when the wire format carries no content-encoding marker; compression is then forced off. */
  compressionCapable?: boolean
  /** The transport serializes the envelope itself (Socket.IO). */
  objectTransport?: boolean
}

export type EnvelopeSender = (request: EncodedRequest, attempt: number, signal?: AbortSignal) => Promise<unknown>

export type EnvelopeDispatcher = (request: EncodedRequest, attempt: number, signal?: AbortSignal) => Promise<void>

export interface ClientQuerySpec {
  serviceName: string
  method: string
  params: unknown
  opts?: ClientCallOptions
  send: EnvelopeSender
  mapError?: (err: unknown) => unknown
}

export interface ClientEmitSpec {
  serviceName: string
  method: string
  params: unknown
  opts?: ClientCallOptions
  type?: MessageType
  send: EnvelopeDispatcher
  mapError?: (err: unknown) => unknown
}

/** The transport-agnostic half of a client; transports own only the wire call. */
export class ClientRuntime {
  readonly transport: string
  readonly serviceName?: string
  readonly instanceId: string
  readonly authToken?: string
  readonly logger: NevoLogger
  readonly codec: Codec
  readonly circuitBreaker: CircuitBreakerRegistry
  readonly retryOptions: ResolvedRetryOptions
  readonly compression: ResolvedCompressionOptions
  private readonly objectTransport: boolean
  private readonly traceEnabled: boolean
  private readonly labelCache = new Map<string, Record<string, string>>()
  readonly tracer: NevoTracer
  readonly metrics: MetricsRegistry
  readonly shutdown = new GracefulShutdown()
  readonly maxPayloadBytes: number
  private readonly idempotencyMode: IdempotencyMode
  readonly idempotencyCache: LruIdempotencyCache<IdempotencyEnvelope<unknown>>
  readonly devtoolsBus: DevToolsBus | null
  private readonly deadlineMs?: number
  private readonly attemptTimeoutMs?: number
  readonly timeoutMs: number
  readonly debug: boolean
  readonly defaultVersion: string

  private readonly metaStaticPart: Pick<MessageMeta, "service" | "instanceId" | "auth" | "codec">

  constructor(options: TransportClientOptions | undefined, runtime: ClientRuntimeOptions) {
    const opts = options ?? {}
    this.objectTransport = runtime.objectTransport === true
    this.deadlineMs = opts.deadlineMs
    this.attemptTimeoutMs = opts.attemptTimeoutMs
    this.transport = runtime.transport
    this.timeoutMs = (opts["timeoutMs"] as number | undefined) ?? opts.timeout ?? 20000
    this.debug = opts.debug === true
    this.serviceName = opts.serviceName ?? opts.clientId
    this.instanceId = opts.instanceId || randomUUID()
    this.authToken = opts.authToken
    this.logger =
      (opts.logger as NevoLogger) ||
      getDefaultLogger().child({ component: runtime.component ?? `${runtime.transport}-client`, service: this.serviceName })
    this.codec =
      typeof opts.codec === "string"
        ? getCodec(opts.codec)
        : ((opts.codec as Codec | undefined) ?? (runtime.fallbackCodec ? runtime.fallbackCodec() : getDefaultCodec()))
    this.devtoolsBus = opts.devtools === false ? null : opts.devtools instanceof Object ? (opts.devtools as DevToolsBus) : getDevToolsBus()
    this.circuitBreaker = new CircuitBreakerRegistry(opts.circuitBreaker, { registry: opts.devtoolsRegistry, bus: this.devtoolsBus ?? undefined })
    this.retryOptions = resolveRetryOptions(opts.retry)
    const compression = resolveCompressionOptions(opts.compression)
    if (compression.enabled && runtime.compressionCapable === false) {
      this.logger.warn(
        { event: "client.compression_unsupported", transport: runtime.transport },
        `The ${runtime.transport} wire format cannot carry a content-encoding marker; compression is disabled for this client.`
      )
      compression.enabled = false
    }

    this.compression = compression
    const tracer = resolveTracer(opts.tracing)
    this.traceEnabled = !!tracer
    this.tracer = tracer ?? createTracer({ enabled: false })
    this.metrics = resolveMetrics(opts.metrics)
    this.maxPayloadBytes = opts.security?.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES
    this.idempotencyMode = opts.idempotencyMode ?? "auto"
    this.idempotencyCache = new LruIdempotencyCache<IdempotencyEnvelope<unknown>>(opts.idempotency)
    this.defaultVersion = (opts.defaultVersion as string | undefined) || DEFAULT_METHOD_VERSION
    this.metaStaticPart = Object.freeze({
      service: this.serviceName,
      instanceId: this.instanceId,
      auth: this.authToken ? { token: this.authToken } : undefined,
      codec: this.codec.name
    })
  }

  buildMeta(type: MessageType, opts?: ClientCallOptions): MessageMeta {
    return this.tracer.inject({
      ...this.metaStaticPart,
      type,
      ts: Date.now(),
      version: opts?.version || this.defaultVersion,
      idempotencyKey: opts?.idempotencyKey,
      tenantId: opts?.tenantId,
      headers: opts?.headers,
      nevoChainId: resolveOutboundChainId()
    })
  }

  private versionedMethod(method: string, opts?: ClientCallOptions): string {
    return method.includes("@") ? method : formatMethod(method, opts?.version || this.defaultVersion)
  }

  private encodeOwned(envelope: MessageRequest): Uint8Array {
    const raw = this.codec.encode(envelope)
    this.assertOutboundSize(raw)
    const fn = this.codec.encode
    return fn === JsonCodec.prototype.encode || fn === MessagePackCodec.prototype.encode || fn === FastJsonStringifyCodec.prototype.encode
      ? raw
      : new Uint8Array(raw)
  }

  private assertOutboundSize(raw: { byteLength: number }): void {
    if (raw.byteLength > this.maxPayloadBytes) {
      throw new MessagingError(ErrorCode.PAYLOAD_TOO_LARGE, {
        message: `Payload size ${raw.byteLength}B exceeds ${this.maxPayloadBytes}B`,
        size: raw.byteLength,
        limit: this.maxPayloadBytes
      })
    }
  }

  private observeOutbound(byteLength: number): void {
    this.metrics.observeHistogram(NEVO_METRIC_NAMES.payloadBytes, { direction: "out", service: this.serviceName ?? "unknown" }, byteLength)
  }

  encodeSync(method: string, params: unknown, type: MessageType, opts?: ClientCallOptions & { uuid?: string }): EncodedRequest {
    const uuid = opts?.uuid ?? uuidv7()
    const meta = this.buildMeta(type, opts)
    const versioned = this.versionedMethod(method, opts)
    const envelope: MessageRequest = { uuid, method: versioned, params, meta }
    const raw = this.encodeOwned(envelope)
    const compressed = maybeCompress(raw, this.compression)
    meta.contentEncoding = compressed.encoding
    this.observeOutbound(compressed.data.byteLength)
    return { envelope, payload: compressed.data, uuid, method: versioned, meta, encoding: compressed.encoding }
  }

  async encodeAsync(method: string, params: unknown, type: MessageType, opts?: ClientCallOptions & { uuid?: string }): Promise<EncodedRequest> {
    const uuid = opts?.uuid ?? uuidv7()
    const meta = this.buildMeta(type, opts)
    const versioned = this.versionedMethod(method, opts)
    const envelope: MessageRequest = { uuid, method: versioned, params, meta }
    const raw = this.encodeOwned(envelope)
    const compressed = await maybeCompressAsync(raw, this.compression)
    meta.contentEncoding = compressed.encoding
    this.observeOutbound(compressed.data.byteLength)
    return { envelope, payload: compressed.data, uuid, method: versioned, meta, encoding: compressed.encoding }
  }

  private prepare(method: string, params: unknown, type: MessageType, opts: ClientCallOptions): EncodedRequest | Promise<EncodedRequest> {
    if (!this.objectTransport) return this.encode(method, params, type, opts)
    const uuid = uuidv7()
    const meta = this.buildMeta(type, opts)
    const versioned = this.versionedMethod(method, opts)
    meta.contentEncoding = "identity"
    const envelope = { uuid, method: versioned, params, meta }
    // Size the JSON envelope and binary attachments without allocating a codec buffer.
    let bytes = 0
    const text = JSON.stringify(envelope, function (this: Record<string, unknown>, key, value) {
      const original = this[key]
      if (ArrayBuffer.isView(original) || original instanceof ArrayBuffer) {
        bytes += original.byteLength
        return null
      }
      return value
    })
    bytes += Buffer.byteLength(text)
    this.assertOutboundSize({ byteLength: bytes })
    this.observeOutbound(bytes)
    return { uuid, meta, method: versioned, envelope, payload: EMPTY_PAYLOAD, encoding: "identity" }
  }

  encode(method: string, params: unknown, type: MessageType, opts?: ClientCallOptions & { uuid?: string }): EncodedRequest | Promise<EncodedRequest> {
    if (this.compression.async && this.compression.enabled) return this.encodeAsync(method, params, type, opts)
    return this.encodeSync(method, params, type, opts)
  }

  decode<T = unknown>(data: Uint8Array, encoding?: string, codec = this.codec): T | Promise<T> {
    this.metrics.observeHistogram(NEVO_METRIC_NAMES.payloadBytes, { direction: "in", service: this.serviceName ?? "unknown" }, data.byteLength)
    if (!shouldDecompressAsync(data.byteLength, encoding)) {
      const decompressed = maybeDecompress(data, encoding, this.maxPayloadBytes)
      enforcePayloadLimit(decompressed, this.maxPayloadBytes)
      return codec.decode<T>(decompressed)
    }
    return this.decodeAsync<T>(data, encoding, codec)
  }

  async decodeAsync<T = unknown>(data: Uint8Array, encoding?: string, codec = this.codec): Promise<T> {
    const decompressed = await maybeDecompressAsync(data, encoding, this.maxPayloadBytes)
    enforcePayloadLimit(decompressed, this.maxPayloadBytes)
    return codec.decode<T>(decompressed)
  }

  unwrap<T>(envelope: unknown, serviceName: string): T {
    const params = (envelope as { params?: { result?: unknown; error?: any } } | undefined)?.params
    if (params?.result === "error" && params.error) {
      const err = params.error
      throw new MessagingError(err.code, { message: err.message, ...(err.details ?? {}) }, err.service || serviceName)
    }
    return params?.result as T
  }

  breakerKey(serviceName: string, method: string): string {
    return `${serviceName}:${method}`
  }

  private metricLabels(serviceName: string, method: string): Record<string, string> {
    const name = methodLabel(method)
    const key = serviceName.length + ":" + serviceName + name
    let labels = this.labelCache.get(key)
    if (!labels) {
      labels = prepareLabels({ transport: this.transport, service: serviceName, method: name, role: "client" })
      if (this.labelCache.size < 1024) this.labelCache.set(key, labels)
    }
    return labels
  }

  private runTimed<T>(
    spec: ClientQuerySpec | ClientEmitSpec,
    retry: ResolvedRetryOptions,
    startedAt: number | undefined,
    action: (attempt: number, signal: AbortSignal | undefined, check: () => void) => Promise<T>
  ): Promise<T> {
    const { opts, serviceName, method } = spec
    const total = opts?.deadlineMs ?? this.deadlineMs
    const perAttempt = opts?.attemptTimeoutMs ?? this.attemptTimeoutMs
    const attempts = opts?.maxAttempts
    if (attempts !== undefined && (!Number.isSafeInteger(attempts) || attempts < 1)) throw new RangeError("maxAttempts must be a positive integer")
    for (const limit of [total, perAttempt])
      if (limit !== undefined && (!Number.isFinite(limit) || limit <= 0 || limit > 2147483647))
        throw new RangeError("Invalid deadline or attempt timeout")
    const options = attempts === undefined ? retry : { ...retry, maxAttempts: attempts }
    return withTimeLimit(
      total,
      opts?.signal,
      serviceName,
      method,
      (signal, check) =>
        runClientPipeline(
          this.circuitBreaker,
          options,
          this.breakerKey(serviceName, method),
          (attempt, outer) =>
            withTimeLimit(perAttempt, outer, serviceName, method, (inner, checkAttempt) => action(attempt, inner, checkAttempt), undefined, check),
          undefined,
          signal
        ),
      startedAt
    )
  }

  async query<T>(spec: ClientQuerySpec): Promise<T> {
    const { serviceName, method, params, opts, send, mapError } = spec
    assertActive(opts?.signal)
    const deadlineMs = opts?.deadlineMs ?? this.deadlineMs
    const startedAt = deadlineMs === undefined ? undefined : performance.now()
    const labels = metricsEnabled(this.metrics) ? this.metricLabels(serviceName, method) : undefined
    if (labels) this.metrics.incCounter(NEVO_METRIC_NAMES.clientCalls, labels)
    const mode = opts?.idempotencyMode ?? this.idempotencyMode
    const supplied = mode === "off" ? undefined : opts?.idempotencyKey
    const cacheKey =
      supplied && this.idempotencyCache.isEnabled()
        ? clientIdempotencyKey(this.serviceName ?? "", serviceName, opts?.tenantId ?? "", this.versionedMethod(method, opts), supplied)
        : undefined
    const fingerprint = cacheKey ? payloadFingerprint(params) : undefined
    const entry = cacheKey ? this.idempotencyCache.get(cacheKey) : undefined
    if (entry) {
      assertActive(opts?.signal)
      if (startedAt !== undefined && performance.now() - startedAt >= deadlineMs!) throw new TimeoutError(serviceName, method, deadlineMs!)
      // The key must not alias a response produced for a different payload.
      if (entry.f !== undefined && entry.f !== fingerprint) {
        throw new MessagingError(ErrorCode.IDEMPOTENCY_KEY_CONFLICT, {
          message: `Idempotency key was already used for a different request payload on ${method}`
        })
      }
      return entry.v as T
    }

    const retryIdemKey = supplied || (mode === "auto" ? uuidv7() : undefined)

    const result = await this.shutdown.trackInflight(() =>
      this.runTimed<T>(
        spec,
        retryIdemKey ? this.retryOptions : { ...this.retryOptions, enabled: false },
        startedAt,
        async (attempt, signal, check) => {
          const startMs = Date.now()
          let request: EncodedRequest | undefined
          const span = this.traceEnabled
            ? this.tracer.startSpan(`nevo.client.query ${serviceName}.${method}`, {
                "nevo.method": method,
                "nevo.service": serviceName,
                "nevo.codec": this.codec.name,
                "nevo.attempt": attempt
              })
            : null
          try {
            if (signal?.aborted) {
              throw new MessagingError(ErrorCode.CANCELLED, { message: `Request to ${serviceName}.${method} was aborted before dispatch` })
            }
            request = await this.prepare(method, params, "query", {
              ...opts,
              idempotencyKey: retryIdemKey,
              headers: { ...(opts?.headers ?? {}), "nevo-attempt": String(attempt) }
            })
            check()
            const envelope = await send(request, attempt, signal)
            check()
            const value = this.unwrap<T>(envelope, serviceName)
            span?.setStatus({ code: 1 })
            publishClientEvent(this.devtoolsBus, {
              service: serviceName,
              method,
              uuid: request.uuid,
              chainId: request.meta.nevoChainId,
              durationMs: Date.now() - startMs,
              status: "ok",
              transport: this.transport,
              origin: this.serviceName
            })
            return value
          } catch (raw) {
            const err = mapError ? mapError(raw) : raw
            span?.recordException(err)
            span?.setStatus({ code: 2, message: (err as Error)?.message })
            publishClientEvent(this.devtoolsBus, {
              service: serviceName,
              method,
              uuid: request?.uuid,
              chainId: request?.meta.nevoChainId,
              durationMs: Date.now() - startMs,
              status: "error",
              transport: this.transport,
              origin: this.serviceName,
              error: {
                code: err instanceof MessagingError ? err.code : (err as { code?: number })?.code,
                message: (err as Error)?.message ?? String(err)
              }
            })
            throw err
          } finally {
            span?.end()
            if (labels) {
              this.metrics.incCounter(NEVO_METRIC_NAMES.requestsTotal, labels)
              this.metrics.incCounter(NEVO_METRIC_NAMES.clientAttempts, labels)
            }
            if (labels && attempt > 1) {
              this.metrics.incCounter(NEVO_METRIC_NAMES.retries, {
                transport: this.transport,
                service: serviceName,
                method: methodLabel(method)
              })
            }
          }
        }
      )
    )

    if (cacheKey && this.idempotencyCache.isEnabled()) this.idempotencyCache.set(cacheKey, idempotencyEnvelope(result, fingerprint))
    return result
  }

  async emit(spec: ClientEmitSpec): Promise<void> {
    const { serviceName, method, params, opts, send, mapError } = spec
    assertActive(opts?.signal)
    const deadlineMs = opts?.deadlineMs ?? this.deadlineMs
    const startedAt = deadlineMs === undefined ? undefined : performance.now()
    const labels = metricsEnabled(this.metrics) ? this.metricLabels(serviceName, method) : undefined
    if (labels) this.metrics.incCounter(NEVO_METRIC_NAMES.clientCalls, labels)
    const mode = opts?.idempotencyMode ?? this.idempotencyMode
    const idemKey = mode === "off" ? undefined : (opts?.idempotencyKey ?? (mode === "auto" ? uuidv7() : undefined))
    // A retried one-way emit can double-execute non-idempotent effects: a
    // transport failure does not prove the send was lost. Retry only when the
    // caller supplied an idempotency key the server can dedupe on.
    const retryOptions = idemKey && opts?.idempotencyKey ? this.retryOptions : { ...this.retryOptions, enabled: false }
    return this.shutdown.trackInflight(() =>
      this.runTimed<void>(spec, retryOptions, startedAt, async (attempt, signal, check) => {
        try {
          if (signal?.aborted) {
            throw new MessagingError(ErrorCode.CANCELLED, { message: `Emit to ${serviceName}.${method} was aborted before dispatch` })
          }
          if (labels) this.metrics.incCounter(NEVO_METRIC_NAMES.clientAttempts, labels)
          const request = await this.prepare(method, params, spec.type ?? "emit", { ...opts, idempotencyKey: idemKey })
          check()
          await send(request, attempt, signal)
          check()
        } catch (raw) {
          throw mapError ? mapError(raw) : raw
        }
      })
    )
  }

  async close(timeoutMs = 30_000): Promise<void> {
    await this.shutdown.shutdown(timeoutMs)
  }
}
