import { createHistogram, monitorEventLoopDelay, performance, PerformanceObserver } from "node:perf_hooks"
import { setImmediate as yieldEventLoop } from "node:timers/promises"

export interface Workload {
  run(index: number): void | Promise<void>
  close?(): void | Promise<void>
  diagnostics?(): Record<string, number>
  verify?(): void | Promise<void>
}

export type RunLimit = { iterations: number } | { durationMs: number }

export async function measure(workload: Workload, concurrency: number, limit: RunLimit, warmup: number) {
  // Each worker owns a slot while it executes an operation. A failed operation
  // stops new work, and remaining operations settle before resources are closed.
  async function runBatch(startIndex: number, batchLimit: RunLimit, record?: (elapsedNs: bigint) => void): Promise<number> {
    const deadline = "durationMs" in batchLimit ? performance.now() + batchLimit.durationMs : Number.POSITIVE_INFINITY
    const endIndex = "iterations" in batchLimit ? startIndex + batchLimit.iterations : Number.POSITIVE_INFINITY
    let next = startIndex
    let done = 0
    let failed = false
    const workerCount = "iterations" in batchLimit ? Math.min(batchLimit.iterations, concurrency) : concurrency
    const worker = async () => {
      let sinceYield = 0
      try {
        while (!failed && next < endIndex && performance.now() < deadline) {
          const index = next++
          const started = process.hrtime.bigint()
          const op = workload.run(index)
          if (op !== undefined) await op
          record?.(process.hrtime.bigint() - started)
          done++
          if (++sinceYield === 16) {
            sinceYield = 0
            await yieldEventLoop()
          }
        }
      } catch (err) {
        failed = true
        throw err
      }
    }
    const results = await Promise.allSettled(Array.from({ length: workerCount }, worker))
    for (const result of results) if (result.status === "rejected") throw result.reason
    return done
  }

  await runBatch(-warmup, { iterations: warmup })
  const latencies = createHistogram({ lowest: 1, highest: 60_000_000_000, figures: 3 })
  const loop = monitorEventLoopDelay({ resolution: 10 })
  loop.enable()
  const memoryBefore = process.memoryUsage()
  let rssPeak = memoryBefore.rss
  let heapPeak = memoryBefore.heapUsed
  const sampler = setInterval(() => {
    const current = process.memoryUsage()
    rssPeak = Math.max(rssPeak, current.rss)
    heapPeak = Math.max(heapPeak, current.heapUsed)
  }, 20)
  sampler.unref()
  let gcEvents = 0
  let gcMs = 0
  const start = performance.now()
  let end = Number.POSITIVE_INFINITY
  const addGcEntries = (entries: ReturnType<PerformanceObserver["takeRecords"]>) => {
    for (const entry of entries) {
      if (entry.startTime >= start && entry.startTime < end) {
        gcEvents++
        gcMs += entry.duration
      }
    }
  }
  const gc = new PerformanceObserver((list) => addGcEntries(list.getEntries()))
  gc.observe({ entryTypes: ["gc"] })
  try {
    const operations = await runBatch(0, limit, (nanos) => latencies.record(nanos > 0n ? nanos : 1n))
    end = performance.now()
    const memoryAfter = process.memoryUsage()
    // Allow the pending observer callback to report the last collection.
    await yieldEventLoop()
    addGcEntries(gc.takeRecords())
    const elapsedMs = end - start
    return {
      operations,
      elapsedMs,
      operationsPerSecond: (operations * 1_000) / elapsedMs,
      latencyMs: {
        p50: latencies.percentile(50) / 1e6,
        p95: latencies.percentile(95) / 1e6,
        p99: latencies.percentile(99) / 1e6,
        max: latencies.max / 1e6
      },
      eventLoopDelayMs: loop.count ? { p99: loop.percentile(99) / 1e6, max: loop.max / 1e6, samples: loop.count } : null,
      gc: { events: gcEvents, durationMs: gcMs },
      memory: {
        rssBeforeBytes: memoryBefore.rss,
        rssAfterBytes: memoryAfter.rss,
        rssPeakSampleBytes: Math.max(rssPeak, memoryAfter.rss),
        heapUsedBeforeBytes: memoryBefore.heapUsed,
        heapUsedAfterBytes: memoryAfter.heapUsed,
        heapUsedPeakSampleBytes: Math.max(heapPeak, memoryAfter.heapUsed)
      },
      diagnostics: workload.diagnostics?.()
    }
  } finally {
    clearInterval(sampler)
    gc.disconnect()
    loop.disable()
  }
}
