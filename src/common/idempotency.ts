import { serialize } from "node:v8"
import { createHash } from "node:crypto"
import type { IdempotencyOptions } from "./types"
import { stringifyWithBigInt } from "./bigint.utils"

/**
 * Scope a key by caller, target service, tenant and versioned method.
 * Version is folded into the method so a version change is a cache miss.
 */
export function clientIdempotencyKey(callerService: string, targetService: string, tenantId: string, method: string, idempotencyKey: string): string {
  return `${callerService.length}:${callerService}|${targetService.length}:${targetService}|${tenantId.length}:${tenantId}|${method.length}:${method}|${idempotencyKey}`
}

export function payloadFingerprint(params: unknown): string {
  let serialized: string
  try {
    serialized = stringifyWithBigInt(params ?? null) ?? "null"
  } catch {
    return "unserializable"
  }
  return createHash("sha256").update(serialized).digest("base64url").slice(0, 22)
}

export interface ServerIdempotencyKeyInput {
  callerService?: string
  targetService?: string
  tenantId?: string
  method: string
  suppliedKey?: string
  envelopeUuid?: string
}

/** Scoped by caller, target service, tenant and method. */
export function serverIdempotencyKey(input: ServerIdempotencyKeyInput): string | undefined {
  const base = input.suppliedKey || input.envelopeUuid
  if (!base) return undefined
  // Empty, not a placeholder: an absent caller must not alias one named "anon".
  return `v2|${clientIdempotencyKey(input.callerService ?? "", input.targetService ?? "", input.tenantId ?? "", input.method, base)}`
}

function detachBuffers(value: unknown, depth = 0): unknown {
  if (depth > 4 || value == null) return value
  if (value instanceof Uint8Array) {
    if (value.byteOffset !== 0 || value.byteLength !== value.buffer.byteLength) {
      const copy = Buffer.allocUnsafeSlow(value.byteLength)
      copy.set(value)
      return copy
    }
    return value
  }
  if (typeof value === "object") {
    // Copy only the path to a detached slice. Never write into the caller's DTO.
    let copy: Record<string, unknown> | undefined
    const record = value as Record<string, unknown>
    for (const k of Object.keys(record)) {
      const item = record[k]
      if (!item || typeof item !== "object") continue
      const detached = detachBuffers(item, depth + 1)
      if (detached === item) continue
      copy ??= Array.isArray(value) ? (value.slice() as unknown as Record<string, unknown>) : { ...record }
      copy[k] = detached
    }
    return copy ?? value
  }
  return value
}

interface Node<T> {
  key: string
  value: T
  weight: number
  expiresAt: number
  prev: Node<T> | null
  next: Node<T> | null
}

export class LruIdempotencyCache<T = unknown> {
  private readonly map = new Map<string, Node<T>>()
  private head: Node<T> | null = null
  private tail: Node<T> | null = null
  private weight = 0
  private readonly maxBytes: number
  private readonly maxEntries: number
  private readonly ttlMs: number
  private readonly enabled: boolean

  constructor(opts?: IdempotencyOptions) {
    this.enabled = opts?.enabled !== false
    this.maxBytes = opts?.maxBytes ?? Infinity
    if (!(this.maxBytes >= 0)) throw new RangeError("maxBytes must be non-negative")
    this.maxEntries = opts?.maxEntries ?? 10000
    this.ttlMs = opts?.ttlMs ?? 5 * 60_000
  }

  isEnabled(): boolean {
    return this.enabled
  }
  size(): number {
    return this.map.size
  }

  private detach(node: Node<T>): void {
    if (node.prev) node.prev.next = node.next
    else this.head = node.next
    if (node.next) node.next.prev = node.prev
    else this.tail = node.prev
    node.prev = null
    node.next = null
  }

  private moveToHead(node: Node<T>): void {
    if (this.head === node) return
    this.detach(node)
    node.next = this.head
    if (this.head) this.head.prev = node
    this.head = node
    if (!this.tail) this.tail = node
  }

  private appendHead(node: Node<T>): void {
    node.next = this.head
    if (this.head) this.head.prev = node
    this.head = node
    if (!this.tail) this.tail = node
  }

  private dropTail(): void {
    if (!this.tail) return
    const node = this.tail
    this.delete(node.key)
  }

  has(key: string): boolean {
    if (!this.enabled) return false
    const node = this.map.get(key)
    if (!node) return false
    if (Date.now() > node.expiresAt) {
      this.delete(key)
      return false
    }
    this.moveToHead(node)
    return true
  }

  get(key: string): T | undefined {
    if (!this.enabled) return undefined
    const node = this.map.get(key)
    if (!node) return undefined
    if (Date.now() > node.expiresAt) {
      this.delete(key)
      return undefined
    }
    this.moveToHead(node)
    return node.value
  }

  set(key: string, value: T): void {
    if (!this.enabled) return
    let weight = 0
    if (Number.isFinite(this.maxBytes)) {
      try {
        weight = Buffer.byteLength(key) + serialize(value).byteLength
      } catch {
        this.delete(key)
        return
      }
      if (weight > this.maxBytes) {
        this.delete(key)
        return
      }
    }
    const detached = detachBuffers(value) as T
    const existing = this.map.get(key)
    const expiresAt = Date.now() + this.ttlMs
    if (existing) {
      this.weight += weight - existing.weight
      existing.weight = weight
      existing.value = detached
      existing.expiresAt = expiresAt
      this.moveToHead(existing)
      while (this.tail && this.weight > this.maxBytes) this.dropTail()
      return
    }
    this.weight += weight
    const node: Node<T> = { weight, key, value: detached, expiresAt, prev: null, next: null }
    this.map.set(key, node)
    this.appendHead(node)
    while (this.tail && (this.map.size > this.maxEntries || this.weight > this.maxBytes)) this.dropTail()
  }

  /** Remove `key` entirely so a later {@link has}/{@link get} reports absent. Returns true when removed. */
  delete(key: string): boolean {
    const node = this.map.get(key)
    if (!node) return false
    this.weight -= node.weight
    this.detach(node)
    this.map.delete(key)
    return true
  }

  clear(): void {
    this.weight = 0
    this.map.clear()
    this.head = null
    this.tail = null
  }
}
