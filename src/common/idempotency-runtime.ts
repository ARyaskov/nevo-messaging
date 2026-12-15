import { LruIdempotencyCache } from "./idempotency"
import { idempotencyEnvelope, type IdempotencyEnvelope, type IdempotencyStore } from "./idempotency-store"
import type { IdempotencyOptions } from "./types"
import { getDefaultLogger, type NevoLogger } from "./logger"
import { ErrorCode } from "./error-code"
import { MessagingError } from "./errors"

/** Shared two-tier (L1 LRU + in-process leader election + distributed claim) idempotency runtime. */
export type IdempotencyBegin<T> = { status: "hit"; value: T } | { status: "conflict" } | { status: "pending" } | { status: "execute" }

export interface TwoTierIdempotencyOptions<T> {
  /** Provide an existing L1 cache (e.g. to share with a subclass field). */
  l1?: LruIdempotencyCache<IdempotencyEnvelope<T>>
  /** Otherwise construct one from these options. */
  l1Options?: IdempotencyOptions
  /** Optional distributed L2 (Redis, …). */
  distributed?: IdempotencyStore<IdempotencyEnvelope<T>>
  logger?: NevoLogger
  /** Maximum wait for an in-flight result. Default 5s. */
  awaitTimeoutMs?: number
}

type LeaseOutcome<T> = { status: "complete"; entry: IdempotencyEnvelope<T> } | { status: "pending"; fingerprint?: string } | { status: "retry" }

interface Leader<T> {
  waiters: Set<(outcome: LeaseOutcome<T>) => void>
  fingerprint?: string
  store?: IdempotencyStore<IdempotencyEnvelope<T>>
  token?: string
  committing?: boolean
}

function fingerprintConflicts(stored: string | undefined, incoming: string | undefined): boolean {
  return stored !== undefined && incoming !== undefined && stored !== incoming
}

export class TwoTierIdempotency<T> {
  private readonly l1: LruIdempotencyCache<IdempotencyEnvelope<T>>
  private readonly distributed?: IdempotencyStore<IdempotencyEnvelope<T>>
  private readonly logger: NevoLogger
  private readonly awaitTimeoutMs: number
  private readonly leaders = new Map<string, Leader<T>>()

  constructor(opts?: TwoTierIdempotencyOptions<T>) {
    this.l1 = opts?.l1 ?? new LruIdempotencyCache<IdempotencyEnvelope<T>>(opts?.l1Options)
    this.distributed = opts?.distributed
    this.logger = (opts?.logger ?? getDefaultLogger()).child({ component: "idempotency" })
    this.awaitTimeoutMs = opts?.awaitTimeoutMs ?? 5_000
  }

  /** The L1 cache, for callers that want to keep a field pointing at it. */
  get local(): LruIdempotencyCache<IdempotencyEnvelope<T>> {
    return this.l1
  }

  isEnabled(): boolean {
    return this.l1.isEnabled() || (this.distributed?.isEnabled() ?? false)
  }

  /** On `execute` the caller must {@link commit} or {@link release}. */
  async begin(key: string, fingerprint?: string): Promise<IdempotencyBegin<T>> {
    if (!key || !this.isEnabled()) return { status: "execute" }

    const deadline = performance.now() + this.awaitTimeoutMs
    const complete = (entry: IdempotencyEnvelope<T>): IdempotencyBegin<T> =>
      fingerprintConflicts(entry.f, fingerprint) ? { status: "conflict" } : { status: "hit", value: entry.v }
    const pending = (ownerFingerprint?: string): IdempotencyBegin<T> =>
      fingerprintConflicts(ownerFingerprint, fingerprint) ? { status: "conflict" } : { status: "pending" }

    while (true) {
      const entry = this.l1.get(key)
      if (entry !== undefined) return complete(entry)

      const current = this.leaders.get(key)
      if (!current) break
      if (fingerprintConflicts(current.fingerprint, fingerprint)) return { status: "conflict" }
      const remainingMs = deadline - performance.now()
      if (remainingMs <= 0) return pending()
      const outcome = await this.waitForLeader(current, remainingMs)
      if (outcome.status === "complete") return complete(outcome.entry)
      if (outcome.status === "pending") return pending(outcome.fingerprint)
      if (performance.now() >= deadline) return pending()
    }

    // No await before setting the leader. Local followers share its outcome.
    const leader: Leader<T> = { waiters: new Set() }
    this.leaders.set(key, leader)
    const store = this.distributed
    if (!store?.isEnabled()) {
      leader.fingerprint = fingerprint
      return { status: "execute" }
    }

    try {
      if (!store.claim) {
        // Legacy stores act as a remote cache and do not coordinate execution.
        const existing = await store.get(key)
        if (existing !== undefined) return complete(this.complete(key, existing))
        leader.store = store
        leader.fingerprint = fingerprint
        return { status: "execute" }
      }

      const claim = await store.claim(key, { fingerprint })
      if (claim.acquired) {
        // An explicitly fail-open fenced store has no reservation to commit.
        if (!store.commitClaim || claim.token !== undefined) leader.store = store
        leader.token = claim.token
        leader.fingerprint = fingerprint
        return { status: "execute" }
      }

      const { fingerprint: ownerFingerprint } = claim
      let existing = claim.existing
      if (existing === undefined && !fingerprintConflicts(ownerFingerprint, fingerprint) && store.awaitResult) {
        const remainingMs = Math.max(0, deadline - performance.now())
        if (remainingMs > 0) existing = await store.awaitResult(key, { timeoutMs: remainingMs })
      }
      if (existing !== undefined) return complete(this.complete(key, existing))

      this.finish(key, { status: "pending", fingerprint: ownerFingerprint })
      return pending(ownerFingerprint)
    } catch (err) {
      this.finish(key, { status: "pending" })
      throw err
    }
  }

  /** Persist the completed response before making it visible to local waiters. */
  async commit(key: string, value: T, fingerprint?: string): Promise<void> {
    if (!key) return
    const leader = this.leaders.get(key)
    const entry = idempotencyEnvelope(value, fingerprint)
    if (leader?.store) {
      leader.committing = true
      try {
        if (leader.token !== undefined && leader.store.commitClaim) {
          if (!(await leader.store.commitClaim(key, leader.token, entry))) {
            throw new Error("Idempotency claim was lost before the result could be stored")
          }
        } else {
          await leader.store.set(key, entry)
        }
      } catch (err) {
        this.logger.warn({ event: "idem.commit.write.failed", err: (err as Error)?.message }, "Could not commit the idempotency result")
        this.finish(key, { status: "pending" })
        throw new MessagingError(ErrorCode.SERVICE_UNAVAILABLE, {
          message: "The idempotency result could not be recorded",
          retryable: true
        })
      }
    }
    this.complete(key, entry)
  }

  /** Drop a reservation acquired for an unsuccessful handler. */
  async release(key: string, _err?: unknown): Promise<void> {
    if (!key) return
    const leader = this.leaders.get(key)
    if (!leader || leader.committing) return
    try {
      if (leader.token !== undefined && leader.store?.releaseClaim) {
        await leader.store.releaseClaim(key, leader.token)
      } else if (leader.store?.claim && leader.store.delete) {
        await leader.store.delete(key)
      }
    } finally {
      // Keep the local lease until release completes so a new local leader
      // cannot race a distributed release of the previous reservation.
      this.finish(key, { status: "retry" })
    }
  }

  private waitForLeader(leader: Leader<T>, remainingMs: number): Promise<LeaseOutcome<T>> {
    return new Promise((resolve) => {
      const settle = (outcome: LeaseOutcome<T>) => {
        clearTimeout(timer)
        leader.waiters.delete(settle)
        resolve(outcome)
      }
      const timer = setTimeout(() => settle({ status: "pending" }), Math.ceil(remainingMs))
      leader.waiters.add(settle)
    })
  }

  private complete(key: string, entry: IdempotencyEnvelope<T>): IdempotencyEnvelope<T> {
    this.l1.set(key, entry)
    this.finish(key, { status: "complete", entry })
    return entry
  }

  private finish(key: string, outcome: LeaseOutcome<T>): void {
    const leader = this.leaders.get(key)
    this.leaders.delete(key)
    for (const waiter of leader?.waiters ?? []) waiter(outcome)
  }
}
