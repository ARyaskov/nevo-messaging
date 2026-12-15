import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { setImmediate as tick } from "node:timers/promises"
import { test } from "node:test"
import { connect } from "@nats-io/transport-node"
import { jetstreamManager } from "@nats-io/jetstream"
import { JsonCodec } from "../src/common/codec"
import { getJetStreamHelper, type JsSubscription } from "../src/transports/nats/jetstream"

const servers = process.env["NEVO_TEST_NATS_URL"]

test(
  "JetStream unsubscribe waits for the active acknowledgement and leaves queued deliveries pending",
  {
    skip: servers ? false : "NEVO_TEST_NATS_URL is not set",
    timeout: 10_000
  },
  async () => {
    const streamName = `NEVO_TEST_${randomUUID().replace(/-/g, "")}`
    const subject = `nevo.test.${streamName}`
    const durableName = "worker"
    const nc = await connect({ servers, maxReconnectAttempts: 0 })
    const manager = await jetstreamManager(nc)
    const helper = getJetStreamHelper(nc, { codec: new JsonCodec() })
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const deliveries: number[] = []
    const closing: number[] = []
    let subscription: JsSubscription | undefined

    try {
      await helper.ensureStream({ streamName, subjects: [subject] })
      await helper.publish(subject, { id: 1 })
      await helper.publish(subject, { id: 2 })
      subscription = await helper.pullSubscribe<{ id: number }>({ streamName, durableName, filterSubject: subject }, async ({ id }, ctx) => {
        deliveries.push(id)
        entered.resolve()
        await release.promise
        ctx.ack()
      })
      await entered.promise
      const firstClose = subscription.unsubscribe().then(() => closing.push(1))
      const secondClose = subscription.unsubscribe().then(() => closing.push(2))
      try {
        await tick()
        assert.deepEqual(closing, [])
      } finally {
        release.resolve()
        await Promise.all([firstClose, secondClose])
      }
      await nc.flush()
      const info = await manager.consumers.info(streamName, durableName)
      assert.equal(info.config.ack_policy, "explicit")
      assert.equal(info.ack_floor.stream_seq, 1)
      assert.deepEqual(deliveries, [1])
    } finally {
      release.resolve()
      await subscription?.unsubscribe()
      await manager.streams.delete(streamName).catch(() => {})
      await nc.close()
    }
  }
)
