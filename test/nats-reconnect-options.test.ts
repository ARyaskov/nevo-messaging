import "reflect-metadata"
import assert from "node:assert/strict"
import { test } from "node:test"
import type { ConnectionOptions } from "@nats-io/nats-core"
import { bindSignalRouterForTesting, NatsSignalRouter, NevoNatsClient } from "../src"
import { getNatsModule } from "../src/transports/optional-deps"

test("NATS client and router preserve reconnect jitter defaults and explicit zeroes", async (t) => {
  const attempts: ConnectionOptions[] = []
  const dialError = new Error("NATS unavailable")
  t.mock.method(getNatsModule(), "connect", async (options: ConnectionOptions) => {
    attempts.push(options)
    throw dialError
  })

  for (const reconnect of [undefined, { jitterMs: 0, jitterTlsMs: 0, waitOnFirstConnect: false }]) {
    const client = new NevoNatsClient(["catalog"], { reconnect })
    await assert.rejects(client.ensureConnection(), dialError)

    class Service {}
    class Controller {}
    NatsSignalRouter(Service, { reconnect, reuseClient: false })(Controller)
    bindSignalRouterForTesting(Controller)
    const router = new Controller() as Controller & { onModuleInit(): Promise<void> }
    await assert.rejects(router.onModuleInit(), dialError)
  }

  assert.equal(attempts.length, 4)
  for (const attempt of attempts.slice(0, 2)) {
    assert.equal(Object.hasOwn(attempt, "reconnectJitter"), false)
    assert.equal(Object.hasOwn(attempt, "reconnectJitterTLS"), false)
    assert.equal(attempt.waitOnFirstConnect, true)
  }
  for (const attempt of attempts.slice(2)) {
    assert.equal(attempt.reconnectJitter, 0)
    assert.equal(attempt.reconnectJitterTLS, 0)
    assert.equal(attempt.waitOnFirstConnect, false)
  }
})
