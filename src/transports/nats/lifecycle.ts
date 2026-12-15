import { setTimeout as sleep } from "node:timers/promises"
import type { NatsConnection } from "@nats-io/nats-core"

type ReceiverStop = (timeoutMs?: number) => Promise<void>

const receivers = new WeakMap<NatsConnection, Set<ReceiverStop>>()
const closingConnections = new WeakSet<NatsConnection>()

export function registerNatsReceiver(connection: NatsConnection, stop: ReceiverStop): () => void {
  if (closingConnections.has(connection) || connection.isClosed?.()) throw new Error("NATS connection is closing")
  let registered = receivers.get(connection)
  if (!registered) receivers.set(connection, (registered = new Set()))
  registered.add(stop)
  return () => {
    registered.delete(stop)
    if (registered.size === 0) receivers.delete(connection)
  }
}

export async function stopNatsReceivers(connection: NatsConnection, timeoutMs: number): Promise<void> {
  closingConnections.add(connection)
  const registered = [...(receivers.get(connection) ?? [])]
  await Promise.allSettled(registered.map((stop) => stop(timeoutMs)))
}

export async function waitForNatsDrain(work: Promise<unknown>, timeoutMs: number): Promise<boolean> {
  const controller = new AbortController()
  try {
    return await Promise.race([work.then(() => true), sleep(Math.max(0, timeoutMs), false, { signal: controller.signal })])
  } finally {
    controller.abort()
  }
}

export async function drainNatsConnection(connection: NatsConnection, timeoutMs: number): Promise<void> {
  try {
    if (timeoutMs > 0 && (await waitForNatsDrain(connection.drain(), timeoutMs))) return
  } catch {}
  try {
    await connection.close()
  } catch {}
}
