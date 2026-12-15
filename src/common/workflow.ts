import "reflect-metadata"
import { uuidv7 } from "./uuid"
import { getDefaultLogger, type NevoLogger } from "./logger"
import { InMemoryEventStore, type EventStore, type DomainEvent } from "./event-store"
import type { Scheduler } from "./scheduler"
import { defineMethodMetadata, readMethodMetadataMap } from "./method-decorators"

// Workflow engine — Temporal-style durable execution on top of EventStore.
export const WORKFLOW_SUSPEND = Symbol.for("nevo.workflow.suspend")

class WorkflowSuspended extends Error {
  readonly token = WORKFLOW_SUSPEND
  constructor(public readonly reason: string) {
    super(`workflow suspended: ${reason}`)
  }
}

export function isWorkflowSuspended(err: unknown): boolean {
  return err instanceof WorkflowSuspended || (err as { token?: symbol })?.token === WORKFLOW_SUSPEND
}

/** Thrown from `ctx.waitForSignal` when its `timeoutMs` elapses before a signal arrives. */
export class WorkflowSignalTimeout extends Error {
  constructor(public readonly signalName: string) {
    super(`workflow signal "${signalName}" timed out`)
  }
}

export type WorkflowStatus = "running" | "completed" | "failed" | "cancelled" | "suspended"

export interface WorkflowState {
  workflowId: string
  name: string
  status: WorkflowStatus
  input: unknown
  result?: unknown
  error?: string
  startedAt: number
  completedAt?: number
}

export interface WorkflowContext<C = unknown> {
  readonly workflowId: string
  readonly input: C
  readonly fencingToken?: bigint
  /** Aborted when the engine detects that this execution lost its lease. */
  readonly signal: AbortSignal
  step<T>(name: string, fn: () => Promise<T> | T): Promise<T>
  sleep(ms: number): Promise<void>
  waitForSignal<T = unknown>(name: string, opts?: { timeoutMs?: number }): Promise<T>
  now(): number
}

export type WorkflowFn<C = unknown, R = unknown> = (ctx: WorkflowContext<C>) => Promise<R> | R

interface ConsumedSignal {
  name: string
  index: number
}

interface WorkflowReplayState {
  steps: Map<string, unknown>
  sleepStarted: Set<string>
  sleepDone: Set<string>
  signals: Map<string, unknown[]>
  consumedByOrdinal: Map<number, ConsumedSignal>
  claimed: Set<string>
  signalTimeouts: Set<number>
  signalTimeoutScheduled: Set<number>
  nows: Map<number, number>
  input: unknown
  status: WorkflowStatus
}

/** Cross-process mutual exclusion for one workflow run. */
export interface WorkflowLock {
  acquireFenced?(workflowId: string, owner: string, leaseMs: number): Promise<bigint | null>
  acquire(workflowId: string, owner: string, leaseMs: number): Promise<boolean>
  release(workflowId: string, owner: string): Promise<void>
  renew?(workflowId: string, owner: string, leaseMs: number): Promise<boolean>
  owns?(workflowId: string, owner: string): boolean | Promise<boolean>
  /** Atomically append if the lease is owned. Return undefined for an unsupported event store. */
  appendIfOwned?(store: EventStore, workflowId: string, owner: string, event: WorkflowEventInput): Promise<boolean | undefined>
}

type WorkflowEventInput = Parameters<EventStore["append"]>[0]

class WorkflowLeaseLost extends Error {
  constructor() {
    super("Workflow lease lost during execution")
  }
}

interface WorkflowExecution {
  fencingToken?: bigint
  signal: AbortSignal
  assertOwned(): Promise<void>
  append(event: WorkflowEventInput): Promise<void>
}

export interface WorkflowEngineOptions {
  store?: EventStore
  scheduler?: Scheduler
  logger?: NevoLogger
  /** Required for multi-replica deployments; omitting it leaves only the in-process queue. */
  lock?: WorkflowLock
  lockLeaseMs?: number
}

interface WorkflowRunResult {
  status: WorkflowStatus
  result?: unknown
  error?: string
}

const WAKEUP_TASK_NAME = "nevo.workflow.wake"

type WakeupPayload =
  | { workflowId: string }
  | { workflowId: string; kind: "sleep"; ordinal: number }
  | { workflowId: string; kind: "signal-timeout"; ordinal: number; name: string }

export class WorkflowEngine {
  private readonly store: EventStore
  private readonly scheduler?: Scheduler
  private readonly logger: NevoLogger
  private readonly workflows = new Map<string, WorkflowFn<any, any>>()
  private readonly executionQueues = new Map<string, Promise<void>>()
  private readonly lock?: WorkflowLock
  private readonly lockLeaseMs: number

  constructor(opts: WorkflowEngineOptions = {}) {
    this.store = opts.store ?? new InMemoryEventStore()
    this.scheduler = opts.scheduler
    this.lock = opts.lock
    this.lockLeaseMs = Math.max(1_000, opts.lockLeaseMs ?? 60_000)
    this.logger = (opts.logger ?? getDefaultLogger()).child({ component: "workflow" })

    if (this.scheduler) {
      this.scheduler.registerHandler(WAKEUP_TASK_NAME, async (payload: WakeupPayload) => {
        await this.onWakeup(payload).catch((err) => {
          this.logger.warn({ event: "workflow.wake.failed", workflowId: payload.workflowId, err: (err as Error)?.message })
        })
      })
    }
  }

  register<C = unknown, R = unknown>(name: string, fn: WorkflowFn<C, R>): void {
    this.workflows.set(name, fn as WorkflowFn<any, any>)
  }

  /** Start a new workflow run. Returns the workflowId immediately. */
  async start<C>(name: string, input: C, opts?: { workflowId?: string }): Promise<{ workflowId: string; result?: unknown; status: WorkflowStatus }> {
    if (!this.workflows.has(name)) {
      throw new Error(`WorkflowEngine: workflow "${name}" is not registered`)
    }
    const workflowId = opts?.workflowId ?? uuidv7()
    await this.store.append({
      type: "workflow.started",
      aggregateId: workflowId,
      payload: { name, input }
    })
    const run = await this.execute(workflowId)
    return { workflowId, status: run.status, result: run.result }
  }

  /** Re-enter a workflow that previously suspended. Used by wake-ups and signals. */
  async resume(workflowId: string): Promise<WorkflowRunResult> {
    return this.execute(workflowId)
  }

  /** Send a signal to a suspended workflow; awakens it if waiting on that signal. */
  async signal(workflowId: string, name: string, payload: unknown): Promise<void> {
    await this.store.append({
      type: "workflow.signal.received",
      aggregateId: workflowId,
      payload: { name, value: payload }
    })
    await this.resume(workflowId)
  }

  /** Cancel a workflow. The next call to a suspended ctx.* will throw. */
  async cancel(workflowId: string): Promise<void> {
    await this.store.append({
      type: "workflow.cancelled",
      aggregateId: workflowId,
      payload: {}
    })
  }

  /** Get the current state of a workflow by reading its history. */
  async getState(workflowId: string): Promise<WorkflowState | null> {
    const events = await this.store.read({ aggregateId: workflowId })
    if (events.length === 0) return null
    const start = events.find((e) => e.type === "workflow.started")
    if (!start) return null
    const started = start.payload as { name: string; input: unknown }
    const last = events[events.length - 1]
    const completed = events.find((e) => e.type === "workflow.completed")
    const failed = events.find((e) => e.type === "workflow.failed")
    const cancelled = events.find((e) => e.type === "workflow.cancelled")
    let status: WorkflowStatus = "running"
    if (completed) status = "completed"
    else if (failed) status = "failed"
    else if (cancelled) status = "cancelled"
    else if (events.some((e) => e.type === "workflow.suspended")) status = "suspended"
    return {
      workflowId,
      name: started.name,
      status,
      input: started.input,
      result: completed ? (completed.payload as { result: unknown }).result : undefined,
      error: failed ? (failed.payload as { error: string }).error : undefined,
      startedAt: start.ts,
      completedAt: completed?.ts ?? failed?.ts ?? cancelled?.ts ?? (status === "suspended" ? undefined : last.ts)
    }
  }

  private async onWakeup(payload: WakeupPayload): Promise<void> {
    const kind = (payload as { kind?: string }).kind
    if (kind === "sleep") {
      const p = payload as { workflowId: string; ordinal: number }
      const events = await this.store.read({ aggregateId: p.workflowId })
      const already = events.some((e) => e.type === "workflow.sleep.completed" && (e.payload as { ordinal: number }).ordinal === p.ordinal)
      if (!already && !this.isTerminal(events)) {
        await this.store.append({
          type: "workflow.sleep.completed",
          aggregateId: p.workflowId,
          payload: { ordinal: p.ordinal }
        })
      }
    } else if (kind === "signal-timeout") {
      const p = payload as { workflowId: string; ordinal: number; name: string }
      const events = await this.store.read({ aggregateId: p.workflowId })
      const settled = events.some(
        (e) =>
          (e.type === "workflow.signal.consumed" && (e.payload as { ordinal: number }).ordinal === p.ordinal) ||
          (e.type === "workflow.signal.timeout" && (e.payload as { ordinal: number }).ordinal === p.ordinal)
      )
      if (!settled && !this.isTerminal(events)) {
        await this.store.append({
          type: "workflow.signal.timeout",
          aggregateId: p.workflowId,
          payload: { ordinal: p.ordinal, name: p.name }
        })
      }
    }
    await this.resume(payload.workflowId)
  }

  private isTerminal(events: DomainEvent[]): boolean {
    return events.some((e) => e.type === "workflow.completed" || e.type === "workflow.failed" || e.type === "workflow.cancelled")
  }

  private execute(workflowId: string): Promise<WorkflowRunResult> {
    const tail = this.executionQueues.get(workflowId) ?? Promise.resolve()
    const run = tail.then(() => this.executeUnderLock(workflowId))
    const next = run.then(
      () => undefined,
      () => undefined
    )
    this.executionQueues.set(workflowId, next)
    void next.then(() => {
      if (this.executionQueues.get(workflowId) === next) this.executionQueues.delete(workflowId)
    })
    return run
  }

  /** A run that cannot take the lease reports `suspended` without replaying. */
  private async executeUnderLock(workflowId: string): Promise<WorkflowRunResult> {
    const lock = this.lock
    const abort = new AbortController()
    const owner = uuidv7()
    const loseLease = () => abort.abort(new WorkflowLeaseLost())
    const assertOwned = async () => {
      abort.signal.throwIfAborted()
      if (lock?.owns && !(await lock.owns(workflowId, owner))) loseLease()
      abort.signal.throwIfAborted()
    }
    const execution: WorkflowExecution = {
      signal: abort.signal,
      assertOwned,
      append: async (event) => {
        abort.signal.throwIfAborted()
        const appended = await lock?.appendIfOwned?.(this.store, workflowId, owner, event)
        if (appended === false) {
          loseLease()
          abort.signal.throwIfAborted()
        }
        if (appended !== true) {
          await assertOwned()
          await this.store.append(event)
        }
      }
    }
    if (!lock) return this.executeExclusive(workflowId, execution)

    const token = await lock.acquireFenced?.(workflowId, owner, this.lockLeaseMs)
    const acquired = token === undefined ? await lock.acquire(workflowId, owner, this.lockLeaseMs) : token !== null
    execution.fencingToken = token ?? undefined
    if (!acquired) {
      this.logger.debug({ event: "workflow.lock_busy", workflowId }, "Another replica holds this workflow; skipping the run")
      return { status: "suspended" }
    }

    const renew = lock.renew
    let heartbeat: ReturnType<typeof setTimeout> | undefined
    let running = true
    const scheduleHeartbeat = () => {
      if (!renew || !running || abort.signal.aborted) return
      heartbeat = setTimeout(
        async () => {
          try {
            const renewed = await renew.call(lock, workflowId, owner, this.lockLeaseMs)
            if (running && !renewed) loseLease()
          } catch (err) {
            if (running) {
              this.logger.warn({ event: "workflow.lock_renew_failed", workflowId, err: (err as Error)?.message })
              loseLease()
            }
          }
          scheduleHeartbeat()
        },
        Math.floor(this.lockLeaseMs / 3)
      )
      heartbeat.unref?.()
    }
    scheduleHeartbeat()

    try {
      return await this.executeExclusive(workflowId, execution)
    } catch (err) {
      if (!(err instanceof WorkflowLeaseLost) && !abort.signal.aborted) throw err
      this.logger.warn({ event: "workflow.lock_lost", workflowId }, "Workflow execution suspended after losing its lease")
      return { status: "suspended" }
    } finally {
      running = false
      if (heartbeat) clearTimeout(heartbeat)
      try {
        await lock.release(workflowId, owner)
      } catch (err) {
        this.logger.warn({ event: "workflow.lock_release_failed", workflowId, err: (err as Error)?.message })
      }
    }
  }

  private async executeExclusive(workflowId: string, execution: WorkflowExecution): Promise<WorkflowRunResult> {
    const events = await this.store.read({ aggregateId: workflowId })
    const replay = this.buildReplayState(events)
    if (!replay) {
      throw new Error(`WorkflowEngine: no workflow.started event for ${workflowId}`)
    }
    if (replay.status === "completed" || replay.status === "failed" || replay.status === "cancelled") {
      const completion = events.find(
        (e) => e.type.startsWith("workflow.") && (e.type === "workflow.completed" || e.type === "workflow.failed" || e.type === "workflow.cancelled")
      )
      const payload = completion?.payload as { result?: unknown; error?: string } | undefined
      return { status: replay.status, result: payload?.result, error: payload?.error }
    }

    const startEvent = events.find((e) => e.type === "workflow.started")
    const startPayload = startEvent!.payload as { name: string; input: unknown }
    const fn = this.workflows.get(startPayload.name)
    if (!fn) {
      const error = `WorkflowEngine: workflow "${startPayload.name}" is not registered`
      await execution.append({ type: "workflow.failed", aggregateId: workflowId, payload: { error } })
      return { status: "failed", error }
    }

    let sleepOrdinal = 0
    let waitOrdinal = 0
    let nowOrdinal = 0
    const claimed = new Set<string>(replay.claimed)
    const pendingNowAppends: Array<Promise<void>> = []
    const drainNowAppends = async (): Promise<void> => {
      while (pendingNowAppends.length > 0) {
        await Promise.all(pendingNowAppends.splice(0))
      }
    }
    const ctx: WorkflowContext = {
      workflowId,
      input: startPayload.input,
      signal: execution.signal,
      fencingToken: execution.fencingToken,
      now: (): number => {
        execution.signal.throwIfAborted()
        nowOrdinal++
        const key = nowOrdinal
        const recorded = replay.nows.get(key)
        if (recorded !== undefined) return recorded
        const value = Date.now()
        replay.nows.set(key, value)
        const append = execution
          .append({
            type: "workflow.now.recorded",
            aggregateId: workflowId,
            payload: { ordinal: key, value }
          })
          .then(() => undefined)
        append.catch(() => {})
        pendingNowAppends.push(append)
        return value
      },
      step: async <T>(name: string, body: () => Promise<T> | T): Promise<T> => {
        execution.signal.throwIfAborted()
        if (replay.steps.has(name)) {
          return replay.steps.get(name) as T
        }
        await execution.assertOwned()
        const result = await body()
        await drainNowAppends()
        await execution.append({
          type: "workflow.step.completed",
          aggregateId: workflowId,
          payload: { name, result }
        })
        replay.steps.set(name, result)
        return result
      },
      sleep: async (ms: number): Promise<void> => {
        execution.signal.throwIfAborted()
        sleepOrdinal++
        const key = `sleep#${sleepOrdinal}`
        if (replay.sleepDone.has(key)) return
        if (!this.scheduler) {
          throw new Error("WorkflowEngine: ctx.sleep requires a Scheduler — pass one to the engine constructor")
        }
        if (!replay.sleepStarted.has(key)) {
          await drainNowAppends()
          await execution.assertOwned()
          const wake: WakeupPayload = { workflowId, kind: "sleep", ordinal: sleepOrdinal }
          await this.scheduler.enqueueIn(WAKEUP_TASK_NAME, wake, ms, {
            id: `workflow:${workflowId}:sleep:${sleepOrdinal}`
          })
          await execution.append({
            type: "workflow.sleep.started",
            aggregateId: workflowId,
            payload: { ordinal: sleepOrdinal, ms, wakeAt: Date.now() + ms }
          })
          replay.sleepStarted.add(key)
        }
        throw new WorkflowSuspended(`sleep#${sleepOrdinal}`)
      },
      waitForSignal: async <T>(name: string, opts?: { timeoutMs?: number }): Promise<T> => {
        execution.signal.throwIfAborted()
        waitOrdinal++
        const ordinal = waitOrdinal
        const prior = replay.consumedByOrdinal.get(ordinal)
        if (prior) {
          const queue = replay.signals.get(prior.name) ?? []
          return queue[prior.index] as T
        }
        if (replay.signalTimeouts.has(ordinal)) {
          throw new WorkflowSignalTimeout(name)
        }
        const queue = replay.signals.get(name) ?? []
        let index = -1
        for (let i = 0; i < queue.length; i++) {
          if (!claimed.has(`${name}#${i}`)) {
            index = i
            break
          }
        }
        if (index >= 0) {
          claimed.add(`${name}#${index}`)
          await drainNowAppends()
          await execution.append({
            type: "workflow.signal.consumed",
            aggregateId: workflowId,
            payload: { name, index, ordinal }
          })
          return queue[index] as T
        }
        if (opts?.timeoutMs && this.scheduler && !replay.signalTimeoutScheduled.has(ordinal)) {
          await drainNowAppends()
          await execution.assertOwned()
          const wake: WakeupPayload = { workflowId, kind: "signal-timeout", ordinal, name }
          await this.scheduler.enqueueIn(WAKEUP_TASK_NAME, wake, opts.timeoutMs, {
            id: `workflow:${workflowId}:signal-timeout:${ordinal}`
          })
          await execution.append({
            type: "workflow.signal.timeout.scheduled",
            aggregateId: workflowId,
            payload: { ordinal, name }
          })
          replay.signalTimeoutScheduled.add(ordinal)
        }
        throw new WorkflowSuspended(`signal:${name}`)
      }
    }

    try {
      await execution.assertOwned()
      const result = await fn(ctx)
      await drainNowAppends()
      await execution.append({
        type: "workflow.completed",
        aggregateId: workflowId,
        payload: { result }
      })
      return { status: "completed", result }
    } catch (err) {
      if (isWorkflowSuspended(err)) {
        try {
          await drainNowAppends()
        } catch (appendErr) {
          this.logger.warn({ event: "workflow.now.append_failed", workflowId, err: (appendErr as Error)?.message })
        }
        await execution.append({
          type: "workflow.suspended",
          aggregateId: workflowId,
          payload: { reason: (err as WorkflowSuspended).reason }
        })
        return { status: "suspended" }
      }
      try {
        await drainNowAppends()
      } catch {}
      const error = (err as Error)?.message ?? String(err)
      await execution.append({
        type: "workflow.failed",
        aggregateId: workflowId,
        payload: { error }
      })
      return { status: "failed", error }
    }
  }

  private buildReplayState(events: DomainEvent[]): WorkflowReplayState | null {
    const start = events.find((e) => e.type === "workflow.started")
    if (!start) return null
    const state: WorkflowReplayState = {
      steps: new Map(),
      sleepStarted: new Set(),
      sleepDone: new Set(),
      signals: new Map(),
      consumedByOrdinal: new Map(),
      claimed: new Set(),
      signalTimeouts: new Set(),
      signalTimeoutScheduled: new Set(),
      nows: new Map(),
      input: (start.payload as { input: unknown }).input,
      status: "running"
    }
    for (const e of events) {
      switch (e.type) {
        case "workflow.step.completed": {
          const p = e.payload as { name: string; result: unknown }
          state.steps.set(p.name, p.result)
          break
        }
        case "workflow.sleep.started": {
          const p = e.payload as { ordinal: number }
          state.sleepStarted.add(`sleep#${p.ordinal}`)
          break
        }
        case "workflow.sleep.completed": {
          const p = e.payload as { ordinal: number }
          state.sleepDone.add(`sleep#${p.ordinal}`)
          break
        }
        case "workflow.signal.received": {
          const p = e.payload as { name: string; value: unknown }
          const list = state.signals.get(p.name) ?? []
          list.push(p.value)
          state.signals.set(p.name, list)
          break
        }
        case "workflow.signal.consumed": {
          const p = e.payload as { name: string; index: number; ordinal: number }
          state.consumedByOrdinal.set(p.ordinal, { name: p.name, index: p.index })
          state.claimed.add(`${p.name}#${p.index}`)
          break
        }
        case "workflow.signal.timeout": {
          const p = e.payload as { ordinal: number }
          state.signalTimeouts.add(p.ordinal)
          break
        }
        case "workflow.signal.timeout.scheduled": {
          const p = e.payload as { ordinal: number }
          state.signalTimeoutScheduled.add(p.ordinal)
          break
        }
        case "workflow.now.recorded": {
          const p = e.payload as { ordinal: number; value: number }
          state.nows.set(p.ordinal, p.value)
          break
        }
        case "workflow.completed":
          state.status = "completed"
          break
        case "workflow.failed":
          state.status = "failed"
          break
        case "workflow.cancelled":
          state.status = "cancelled"
          break
        case "workflow.suspended":
          state.status = "suspended"
          break
      }
    }
    return state
  }
}

export class InMemoryWorkflowLock implements WorkflowLock {
  private readonly held = new Map<string, { owner: string; expiresAt: number }>()

  async acquire(workflowId: string, owner: string, leaseMs: number): Promise<boolean> {
    const now = Date.now()
    const current = this.held.get(workflowId)
    if (current && current.owner !== owner && current.expiresAt > now) return false
    this.held.set(workflowId, { owner, expiresAt: now + leaseMs })
    return true
  }

  async renew(workflowId: string, owner: string, leaseMs: number): Promise<boolean> {
    if (!this.owns(workflowId, owner)) return false
    this.held.get(workflowId)!.expiresAt = Date.now() + leaseMs
    return true
  }

  owns(workflowId: string, owner: string): boolean {
    const current = this.held.get(workflowId)
    return current?.owner === owner && current.expiresAt > Date.now()
  }

  async appendIfOwned(store: EventStore, workflowId: string, owner: string, event: WorkflowEventInput): Promise<boolean | undefined> {
    if (!(store instanceof InMemoryEventStore)) return undefined
    if (!this.owns(workflowId, owner)) return false
    await store.append(event)
    return true
  }

  async release(workflowId: string, owner: string): Promise<void> {
    const current = this.held.get(workflowId)
    if (current?.owner === owner) this.held.delete(workflowId)
  }
}

// ---------------------------------------------------------------------------
// @Workflow decorator + discovery
// ---------------------------------------------------------------------------

export const NEVO_METHOD_WORKFLOW = "nevo:method:workflow"

export interface WorkflowDecoratorOptions {
  /** Logical name. Defaults to `Class#method`. */
  name?: string
}

interface WorkflowMeta extends WorkflowDecoratorOptions {
  propertyKey: string
}

export function Workflow(options: WorkflowDecoratorOptions = {}): MethodDecorator {
  return (target, propertyKey) => {
    const ctor = (target as any)?.constructor ?? target
    defineMethodMetadata(NEVO_METHOD_WORKFLOW, ctor, propertyKey, { ...options, propertyKey: propertyKey as string })
  }
}

export function getWorkflowMethods(target: any): WorkflowMeta[] {
  const map = readMethodMetadataMap<WorkflowMeta>(NEVO_METHOD_WORKFLOW, target)
  return map ? [...map.values()] : []
}

/** Walk through `instances`, find any `@Workflow` methods, register with the engine. */
export function discoverAndRegisterWorkflows(engine: WorkflowEngine, instances: object[]): Array<{ name: string }> {
  const out: Array<{ name: string }> = []
  for (const instance of instances) {
    const className = instance.constructor?.name ?? "Unknown"
    for (const meta of getWorkflowMethods(instance)) {
      const workflowName = meta.name ?? `${className}#${meta.propertyKey}`
      const method = (instance as any)[meta.propertyKey]
      if (typeof method !== "function") continue
      engine.register(workflowName, (ctx) => method.call(instance, ctx))
      out.push({ name: workflowName })
    }
  }
  return out
}
