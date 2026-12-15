import { test } from "node:test"
import assert from "node:assert/strict"
import { ClientRuntime } from "../src/common/client-runtime"
import { InMemoryMetrics, NEVO_METRIC_NAMES } from "../src/common/metrics"
import { createTracer } from "../src/common/tracing"
test("per-client registry counts logical calls separately from retries and respects disabled tracing", async () => {
  const metrics = new InMemoryMetrics()
  const rt = new ClientRuntime(
    {
      metrics: { registry: metrics },
      tracing: { enabled: false, tracer: createTracer({ enabled: true }) },
      retry: { maxAttempts: 2, baseMs: 0 },
      devtools: false
    },
    { transport: "test" }
  )
  const spec = {
    serviceName: "lookup",
    method: "get",
    params: {},
    send: async (req: any, n: number) => {
      assert.equal(req.meta.trace, undefined)
      if (n === 1) throw new Error("timeout")
      return { params: { result: 1 } }
    }
  }
  await rt.query(spec)
  assert.match(metrics.expose(), new RegExp(NEVO_METRIC_NAMES.clientCalls + "\\{[^}]+\\} 1"))
  assert.match(metrics.expose(), new RegExp(NEVO_METRIC_NAMES.clientAttempts + "\\{[^}]+\\} 2"))
  const before = metrics.expose()
  const muted = new ClientRuntime({ metrics: { enabled: false, registry: metrics }, devtools: false }, { transport: "test" })
  await muted.emit({ ...spec, send: async () => {} })
  assert.equal(metrics.expose(), before)
  assert.equal(muted.metrics.expose(), "\n")
})
