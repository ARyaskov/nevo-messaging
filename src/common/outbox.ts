import { uuidv7 } from "./uuid"
import { mapLimit } from "./concurrency"

export interface OutboxRecord {
  id: string
  serviceName: string
  method: string
  params: unknown
  createdAt: number
  publishedAt?: number
  attempts: number
  status: "pending" | "published" | "failed"
  lastError?: string
  /** Optional ordering key; records sharing one are relayed in `createdAt` order and halt at the first failure. */
  partitionKey?: string
}

/** Outcome of finalizing a claimed record via `markPublished` / `markFailed`. */
export interface OutboxMarkResult {
  /** True if this worker still owned the record and the update applied; false if the claim was stolen or already finalized. */
  owned: boolean
  /** The record's status after the update. Only meaningful when `owned`. */
  status: OutboxRecord["status"]
  /** The attempt count after the update. Only meaningful when `owned`. */
  attempts: number
}

export type OutboxUpdate = { id: string; published: true } | { id: string; published: false; error: string }

export interface OutboxStore {
  /** Persist a pending record. Pass `tx` to write it in the same transaction as the business change; see {@link withOutboxTransaction}. */
  save(record: OutboxRecord, tx?: unknown): Promise<void>
  /** Mark a claimed record published. Returns `owned: false` if the claim was stolen. */
  markPublished(id: string): Promise<OutboxMarkResult>
  /** Record a failed attempt; parks as `failed` once `attempts >= maxAttempts`, else leaves `pending`. Returns `owned: false` if the claim was stolen. */
  markFailed(id: string, error: string, maxAttempts: number): Promise<OutboxMarkResult>
  /** Apply independent publish outcomes in one call and return results in input order. */
  markBatch?(updates: readonly OutboxUpdate[], maxAttempts: number): Promise<OutboxMarkResult[]>
  listPending(limit: number): Promise<OutboxRecord[]>
}

/** Staging buffer used by {@link withOutboxTransaction} for the in-memory store; records are held until `commit()`. */
export class InMemoryOutboxTx {
  readonly staged: OutboxRecord[] = []
  constructor(private readonly onCommit: (records: OutboxRecord[]) => void) {}
  stage(record: OutboxRecord): void {
    this.staged.push(record)
  }
  commit(): void {
    this.onCommit(this.staged.splice(0))
  }
  rollback(): void {
    this.staged.length = 0
  }
}

export interface InMemoryOutboxStoreOptions {
  /** How long a published record is kept before pruning. Default 5 min. */
  publishedRetentionMs?: number
  /** Hard cap on retained published records. Default 10_000. */
  maxPublished?: number
}

export class InMemoryOutboxStore implements OutboxStore {
  private readonly records = new Map<string, OutboxRecord>()
  private readonly publishedRetentionMs: number
  private readonly maxPublished: number

  constructor(opts: InMemoryOutboxStoreOptions = {}) {
    this.publishedRetentionMs = Math.max(0, opts.publishedRetentionMs ?? 5 * 60_000)
    this.maxPublished = Math.max(0, opts.maxPublished ?? 10_000)
  }

  /** Open a staging transaction for {@link withOutboxTransaction}. */
  beginTx(): InMemoryOutboxTx {
    return new InMemoryOutboxTx((records) => {
      for (const r of records) this.records.set(r.id, r)
    })
  }

  async save(record: OutboxRecord, tx?: unknown): Promise<void> {
    if (tx instanceof InMemoryOutboxTx) {
      tx.stage(record)
      return
    }
    this.records.set(record.id, record)
  }

  async markPublished(id: string): Promise<OutboxMarkResult> {
    const r = this.records.get(id)
    if (!r || r.status !== "pending") return { owned: false, status: r?.status ?? "published", attempts: r?.attempts ?? 0 }
    r.status = "published"
    r.publishedAt = Date.now()
    return { owned: true, status: "published", attempts: r.attempts }
  }

  async markFailed(id: string, error: string, maxAttempts: number): Promise<OutboxMarkResult> {
    const r = this.records.get(id)
    if (!r || r.status !== "pending") return { owned: false, status: r?.status ?? "failed", attempts: r?.attempts ?? 0 }
    r.attempts++
    r.lastError = error
    r.status = r.attempts >= maxAttempts ? "failed" : "pending"
    return { owned: true, status: r.status, attempts: r.attempts }
  }

  async listPending(limit: number): Promise<OutboxRecord[]> {
    this.prunePublished()
    const all = [...this.records.values()].sort((a, b) => a.createdAt - b.createdAt)
    const blockedPartitions = new Set<string>()
    const out: OutboxRecord[] = []
    for (const r of all) {
      if (r.partitionKey !== undefined && r.partitionKey !== null) {
        if (blockedPartitions.has(r.partitionKey)) continue
        if (r.status === "failed") {
          blockedPartitions.add(r.partitionKey)
          continue
        }
      }
      if (r.status !== "pending") continue
      out.push(r)
      if (out.length >= limit) break
    }
    return out
  }

  private prunePublished(now = Date.now()): void {
    const published: OutboxRecord[] = []
    for (const r of this.records.values()) {
      if (r.status !== "published") continue
      if (now - (r.publishedAt ?? r.createdAt) > this.publishedRetentionMs) this.records.delete(r.id)
      else published.push(r)
    }
    if (published.length <= this.maxPublished) return
    published.sort((a, b) => (a.publishedAt ?? a.createdAt) - (b.publishedAt ?? b.createdAt))
    for (let i = 0; i < published.length - this.maxPublished; i++) this.records.delete(published[i].id)
  }

  size(): number {
    return this.records.size
  }
}

/** A single message handed to the publisher. */
export interface OutboxEmitItem {
  serviceName: string
  method: string
  params: unknown
  /** Mirrors {@link OutboxRecord.partitionKey} so brokers can key partitions. */
  partitionKey?: string
  opts?: { idempotencyKey: string }
}

/** Per-item outcome from {@link OutboxPublisher.emitBatch}, aligned to the input order. */
export interface OutboxBatchResult {
  ok: boolean
  error?: string
}

export interface OutboxPublisher {
  emit(serviceName: string, method: string, params: unknown, opts?: { partitionKey?: string; idempotencyKey?: string }): Promise<void>
  /** Optional batch fast path. Return a per-item result array for partial success, or `void` for all-or-nothing. */
  emitBatch?(items: OutboxEmitItem[]): Promise<OutboxBatchResult[] | void>
}

export interface OutboxOptions {
  batch?: number
  intervalMs?: number
  maxIdleIntervalMs?: number
  maxAttempts?: number
  partitionConcurrency?: number
  /** Maximum simultaneous sends for unkeyed records without a batch publisher. */
  independentConcurrency?: number
  /** Work for this long before yielding to the event loop during a backlog. Set to 0 for interval-only polling. */
  drainBudgetMs?: number
}

interface FlushResult {
  published: number
  failed: number
  empty: boolean
  allPublished: boolean
}

export class Outbox {
  private timer?: NodeJS.Timeout
  private generation?: symbol
  private activeFlush?: Promise<FlushResult>
  constructor(
    private readonly store: OutboxStore,
    private readonly publisher: OutboxPublisher,
    private readonly opts: OutboxOptions = {}
  ) {}

  /** Append an event to the outbox. Pass `opts.tx` to enlist the write in your business transaction; see {@link withOutboxTransaction}. */
  async enqueue(serviceName: string, method: string, params: unknown, opts: { tx?: unknown; partitionKey?: string } = {}): Promise<string> {
    const id = uuidv7()
    await this.store.save(
      {
        id,
        serviceName,
        method,
        params,
        partitionKey: opts.partitionKey,
        createdAt: Date.now(),
        attempts: 0,
        status: "pending"
      },
      opts.tx
    )
    return id
  }

  async flushOnce(): Promise<{ published: number; failed: number }> {
    const { published, failed } = await this.flush()
    return { published, failed }
  }

  private flush(): Promise<FlushResult> {
    if (this.activeFlush) return this.activeFlush
    const active = this.flushBatch().finally(() => {
      if (this.activeFlush === active) this.activeFlush = undefined
    })
    this.activeFlush = active
    return active
  }

  private async flushBatch(): Promise<FlushResult> {
    const batch = this.opts.batch ?? 50
    const maxAttempts = this.opts.maxAttempts ?? 5
    const pending = await this.store.listPending(batch)
    if (pending.length === 0) return { published: 0, failed: 0, empty: true, allPublished: false }

    const { ordered, independent } = partitionRecords(pending)
    let published = 0
    let failed = 0

    if (independent.length > 0) {
      const r = await this.relayIndependent(independent, maxAttempts)
      published += r.published
      failed += r.failed
    }

    if (ordered.length > 0) {
      const results = await mapLimit(ordered, this.opts.partitionConcurrency ?? 8, (part) => this.relayOrdered(part, maxAttempts))
      for (const r of results) {
        published += r.published
        failed += r.failed
      }
    }

    return { published, failed, empty: false, allPublished: published === pending.length }
  }

  private async relayIndependent(records: OutboxRecord[], maxAttempts: number): Promise<{ published: number; failed: number }> {
    let updates: OutboxUpdate[]
    if (records.length > 1 && this.publisher.emitBatch) {
      const results = await this.callEmitBatch(records)
      updates = records.map(({ id }, i) => {
        const res = results ? (results[i] ?? { ok: false, error: "emitBatch returned no result for this item" }) : { ok: true }
        return res.ok ? { id, published: true } : { id, published: false, error: res.error ?? "emitBatch reported failure" }
      })
    } else {
      const concurrency = this.opts.independentConcurrency ?? 8
      updates = await mapLimit(records, Number.isFinite(concurrency) ? Math.max(1, Math.floor(concurrency)) : 8, async (record) =>
        this.emitRecord(record)
      )
    }

    const marks = this.store.markBatch ? await this.store.markBatch(updates, maxAttempts) : []
    let published = 0
    let failed = 0
    for (let i = 0; i < updates.length; i++) {
      const update = updates[i]
      const mark = this.store.markBatch ? marks[i] : await this.markRecord(update, maxAttempts)
      if (mark?.owned) {
        if (mark.status === "published") published++
        if (mark.status === "failed") failed++
      }
    }
    return { published, failed }
  }

  private async relayOrdered(records: OutboxRecord[], maxAttempts: number): Promise<{ published: number; failed: number }> {
    let published = 0
    let failed = 0
    for (const rec of records) {
      const outcome = await this.emitRecord(rec)
      const mark = await this.markRecord(outcome, maxAttempts)
      if (!mark.owned) break
      if (mark.status === "published") published++
      if (mark.status === "failed") failed++
      if (!outcome.published) break
    }
    return { published, failed }
  }

  private async emitRecord(rec: OutboxRecord): Promise<OutboxUpdate> {
    try {
      await this.publisher.emit(rec.serviceName, rec.method, rec.params, { partitionKey: rec.partitionKey, idempotencyKey: rec.id })
      return { id: rec.id, published: true }
    } catch (err) {
      return { id: rec.id, published: false, error: err instanceof Error ? err.message : String(err) }
    }
  }

  private markRecord(update: OutboxUpdate, maxAttempts: number): Promise<OutboxMarkResult> {
    return update.published ? this.store.markPublished(update.id) : this.store.markFailed(update.id, update.error, maxAttempts)
  }

  private async callEmitBatch(records: OutboxRecord[]): Promise<OutboxBatchResult[] | null> {
    const items: OutboxEmitItem[] = records.map((r) => ({
      serviceName: r.serviceName,
      method: r.method,
      params: r.params,
      partitionKey: r.partitionKey,
      opts: { idempotencyKey: r.id }
    }))
    try {
      const out = await this.publisher.emitBatch!(items)
      return Array.isArray(out) ? out : null
    } catch (err: any) {
      const error = err?.message ?? String(err)
      return records.map(() => ({ ok: false, error }))
    }
  }

  start(): void {
    if (this.generation) return
    const generation = Symbol()
    this.generation = generation
    const intervalMs = this.opts.intervalMs ?? 1000
    const maxIdleMs = Math.max(intervalMs, this.opts.maxIdleIntervalMs ?? intervalMs)
    let pollMs = intervalMs
    const budgetMs = this.opts.drainBudgetMs ?? 100
    const loop = async () => {
      if (this.generation !== generation) return
      const startedAt = performance.now()
      let backlog: boolean
      try {
        let passes = 0
        do {
          const result = await this.flush()
          pollMs = result.empty && passes === 0 ? Math.min(pollMs * 2, maxIdleMs) : intervalMs
          backlog = result.allPublished && budgetMs > 0
          passes++
        } while (backlog && this.generation === generation && passes < 32 && performance.now() - startedAt < budgetMs)
      } catch {
        pollMs = intervalMs
        backlog = false
      }
      if (this.generation !== generation) return
      const elapsed = performance.now() - startedAt
      const delay = backlog ? 0 : Math.max(0, pollMs - elapsed)
      this.timer = setTimeout(loop, delay)
      if (typeof this.timer.unref === "function") this.timer.unref()
    }
    this.timer = setTimeout(loop, intervalMs)
    if (typeof this.timer.unref === "function") this.timer.unref()
  }

  stop(): void {
    this.generation = undefined
    if (this.timer) clearTimeout(this.timer)
    this.timer = undefined
  }
}

/** Split a pending batch into ordered partitions (keyed) and independent records. */
function partitionRecords(records: OutboxRecord[]): { ordered: OutboxRecord[][]; independent: OutboxRecord[] } {
  const byKey = new Map<string, OutboxRecord[]>()
  const independent: OutboxRecord[] = []
  for (const r of records) {
    if (r.partitionKey === undefined || r.partitionKey === null) {
      independent.push(r)
    } else {
      let arr = byKey.get(r.partitionKey)
      if (!arr) {
        arr = []
        byKey.set(r.partitionKey, arr)
      }
      arr.push(r)
    }
  }
  return { ordered: [...byKey.values()], independent }
}

/** Run `fn` inside a single transaction so the outbox row and business state commit or roll back together. `client` may be a pg `Pool` (detected by `connect()`; a dedicated connection is checked out for the transaction), or expose `query(sql)`, `exec(sql)`, or `beginTx()`. */
export async function withOutboxTransaction<T>(client: unknown, fn: (tx: unknown) => Promise<T> | T): Promise<T> {
  const c = client as {
    query?: (sql: string) => Promise<unknown>
    exec?: (sql: string) => unknown
    beginTx?: () => { commit(): void | Promise<void>; rollback(): void | Promise<void> }
    connect?: () => Promise<unknown>
    release?: unknown
  }

  if (typeof c.connect === "function" && typeof c.release !== "function" && typeof c.query === "function") {
    const acquired = (await c.connect()) as { query?: (sql: string) => Promise<unknown>; release?: (err?: unknown) => void } | null | undefined
    const conn =
      acquired && typeof acquired.query === "function"
        ? (acquired as { query: (sql: string) => Promise<unknown> })
        : (c as { query: (sql: string) => Promise<unknown> })
    try {
      await conn.query("BEGIN")
      try {
        const result = await fn(conn)
        await conn.query("COMMIT")
        return result
      } catch (err) {
        try {
          await conn.query("ROLLBACK")
        } catch {}
        throw err
      }
    } finally {
      if (acquired && typeof acquired.release === "function") acquired.release()
    }
  }

  if (typeof c.query === "function") {
    await c.query("BEGIN")
    try {
      const result = await fn(client)
      await c.query("COMMIT")
      return result
    } catch (err) {
      try {
        await c.query("ROLLBACK")
      } catch {}
      throw err
    }
  }

  if (typeof c.exec === "function") {
    c.exec("BEGIN")
    try {
      const result = await fn(client)
      c.exec("COMMIT")
      return result
    } catch (err) {
      try {
        c.exec("ROLLBACK")
      } catch {}
      throw err
    }
  }

  if (typeof c.beginTx === "function") {
    const tx = c.beginTx()
    try {
      const result = await fn(tx)
      await tx.commit()
      return result
    } catch (err) {
      await tx.rollback()
      throw err
    }
  }

  throw new Error(
    "withOutboxTransaction: `client` must expose query(sql) (SQL connection), exec(sql) (node:sqlite), or beginTx() (InMemoryOutboxStore)"
  )
}
