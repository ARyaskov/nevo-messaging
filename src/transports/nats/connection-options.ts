import type { ConnectionOptions } from "@nats-io/nats-core"

export interface NatsConnectionSettings {
  servers?: string[]
  reconnect?: {
    enabled?: boolean
    maxAttempts?: number
    timeWaitMs?: number
    jitterMs?: number
    jitterTlsMs?: number
    waitOnFirstConnect?: boolean
    lazyConnect?: boolean
  }
}

export function natsConnectionOptions(settings?: NatsConnectionSettings): ConnectionOptions {
  const reconnect = settings?.reconnect
  return {
    servers: settings?.servers?.length ? settings.servers : ["nats://127.0.0.1:4222"],
    maxReconnectAttempts: reconnect?.enabled === false ? 0 : (reconnect?.maxAttempts ?? -1),
    reconnectTimeWait: reconnect?.timeWaitMs ?? 5000,
    // An explicit undefined overrides the transport's defaults and produces a NaN delay.
    ...(reconnect?.jitterMs !== undefined && { reconnectJitter: reconnect.jitterMs }),
    ...(reconnect?.jitterTlsMs !== undefined && { reconnectJitterTLS: reconnect.jitterTlsMs }),
    waitOnFirstConnect: reconnect?.waitOnFirstConnect ?? reconnect?.lazyConnect !== true
  }
}
