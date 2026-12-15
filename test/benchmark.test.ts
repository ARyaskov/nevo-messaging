import assert from "node:assert/strict"
import { test } from "node:test"
import { parsePlan } from "../scripts/benchmark/index"
import { codecWorkload, dedupWorkload, makePayload } from "../scripts/benchmark/local"
import { measure } from "../scripts/benchmark/measure"

test("benchmark smoke and matrix plans are deterministic and explicit broker workloads require configuration", () => {
  const smoke = parsePlan(["--smoke"], {})!
  assert.deepEqual(smoke.sizes, [128])
  assert.deepEqual(smoke.concurrency, [4])
  assert.deepEqual(smoke.limit, { iterations: 12 })
  assert.ok(smoke.missingExternal.includes("kafka"))
  const matrix = parsePlan(["--matrix", "--duration-ms=250"], { NEVO_TEST_PG_URL: "configured" })!
  assert.deepEqual(matrix.sizes, [128, 1_024, 16_384, 65_536, 1_048_576])
  assert.deepEqual(matrix.concurrency, [1, 8, 32, 128, 512])
  assert.deepEqual(matrix.limit, { durationMs: 250 })
  assert.ok(matrix.cases.includes("pg-outbox-ordered"))
  assert.throws(() => parsePlan(["--cases=kafka"], {}), /NEVO_TEST_KAFKA_BROKERS/)
  assert.throws(() => parsePlan(["--cases=unknown"]), /Unknown workload/)
  assert.throws(() => parsePlan(["--concurrency=3.5"]), /--concurrency/)
  assert.throws(() => parsePlan(["--iterations=5", "--duration-ms=10"]), /Choose either/)
})

test("benchmark fixed operation count excludes warmup and limits concurrent work", async () => {
  const release = Promise.withResolvers<void>()
  const full = Promise.withResolvers<void>()
  const started: number[] = []
  let active = 0
  let peak = 0
  const result = measure(
    {
      async run(index) {
        started.push(index)
        if (index < 0) return
        peak = Math.max(peak, ++active)
        if (active === 2) full.resolve()
        await release.promise
        active--
      }
    },
    2,
    { iterations: 5 },
    3
  )
  await full.promise
  assert.deepEqual(started, [-3, -2, -1, 0, 1])
  release.resolve()
  const metrics = await result
  assert.equal(peak, 2)
  assert.equal(metrics.operations, 5)
  assert.ok(metrics.latencyMs.p99 >= metrics.latencyMs.p50)
  assert.ok(metrics.operationsPerSecond > 0)
})

test("benchmark propagates a failed oracle after any active work settles", async () => {
  const fail = Promise.withResolvers<void>()
  const secondMayFinish = Promise.withResolvers<void>()
  let finished = false
  let calls = 0
  const result = measure(
    {
      async run(index) {
        calls++
        if (index === 0) {
          await fail.promise
          throw new Error("oracle failed")
        }
        await secondMayFinish.promise
        finished = true
      }
    },
    2,
    { iterations: 10 },
    0
  )
  const checked = assert.rejects(result, (err: Error) => err.message === "oracle failed" && finished)
  fail.resolve()
  await Promise.resolve()
  secondMayFinish.resolve()
  await checked
  assert.equal(calls, 2)
})

test("benchmark local workloads round-trip payloads and detect duplicate handler execution", async () => {
  const payload = makePayload(1024)
  assert.equal(Buffer.byteLength(payload), 1024)
  assert.equal(payload, makePayload(1024))
  for (const name of ["json", "messagepack"] as const) {
    assert.equal((await measure(codecWorkload(name, payload), 1, { iterations: 3 }, 1)).operations, 3)
  }
  for (const name of ["inbox-hit", "inbox-miss", "inbox-concurrent"] as const) {
    assert.equal((await measure(await dedupWorkload(name, payload), 2, { iterations: 3 }, 1)).operations, 3)
  }
})
