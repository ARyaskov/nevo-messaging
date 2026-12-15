import { test } from "node:test"
import assert from "node:assert/strict"
import { configureCompressionWorker, compressionWorkerStats, shutdownCompressionWorker, workerCompress } from "../src/common/compression-worker"
import { maybeCompressAsync, maybeDecompressAsync, resolveCompressionOptions } from "../src/common/compression"
import { ErrorCode } from "../src/common/error-code"
test("worker saturation rejects before copying and does not fall back to unbounded inline work", async () => {
  const data = new Uint8Array(4096)
  const config = resolveCompressionOptions({ enabled: true, threshold: 1 })
  configureCompressionWorker({ enabled: true, poolSize: 1, threshold: 1, maxPendingJobs: 1, maxPendingBytes: data.length })
  try {
    const start = compressionWorkerStats()
    const accepted = workerCompress(data, "gzip")
    assert.equal(compressionWorkerStats().pendingBytes, data.length)
    await assert.rejects(maybeCompressAsync(data, config), { code: ErrorCode.RATE_LIMITED })
    const compressed = await accepted
    assert.equal(compressionWorkerStats().pendingJobs, 0)
    await assert.rejects(maybeDecompressAsync(new Uint8Array(data.length + 1), "gzip"), { code: ErrorCode.RATE_LIMITED })
    assert.deepEqual(await maybeDecompressAsync(compressed, "gzip"), data)
    assert.equal(compressionWorkerStats().rejected, start.rejected + 2)
    assert.equal(compressionWorkerStats().pendingBytes, 0)
  } finally {
    await shutdownCompressionWorker()
  }
})
