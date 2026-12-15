import "reflect-metadata"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { setTimeout as sleep } from "node:timers/promises"
import { test } from "node:test"
import { connect } from "@nats-io/transport-node"
import { JsonCodec } from "../src/common/codec"
import { bindSignalRouterForTesting } from "../src/signal-router.utils"
import { NatsSignalRouter } from "../src/transports/nats/nats.signal-router.decorator"
import { NevoNatsClient } from "../src/transports/nats/nevo-nats.client"

const servers = process.env["NEVO_TEST_NATS_URL"]

test(
  "NATS router drains buffered queue and scatter requests before closing its shared connection",
  { skip: servers ? false : "NEVO_TEST_NATS_URL is not set", timeout: 8000 },
  async () => {
    class Service {}
    class Controller {}
    const subject = `nevo.test.${randomUUID()}`
    const codec = new JsonCodec()
    const receiver = await connect({ servers })
    const sender = await connect({ servers })
    const client = new NevoNatsClient([], { codec, devtools: false }, receiver)
    const release = Promise.withResolvers<void>()
    const entered = Promise.withResolvers<void>()
    const active = new Set<number>()
    const completed: number[] = []

    NatsSignalRouter(Service, { codec, eventPattern: subject, shutdownTimeoutMs: 2000 })(Controller)
    bindSignalRouterForTesting(Controller)
    const router = Object.assign(new Controller(), {
      __nevoNatsUniversalClient: client,
      async handleSignalMessage(id: number) {
        active.add(id)
        if (active.size === 2) entered.resolve()
        await release.promise
        completed.push(id)
        return id
      }
    }) as Controller & { onModuleInit(): Promise<void>; onModuleDestroy(): Promise<void> }

    try {
      await router.onModuleInit()
      await receiver.flush()
      const send = (topic: string, id: number) => sender.request(topic, codec.encode(id), { timeout: 3000 }).then((msg) => codec.decode(msg.data))
      const first = Promise.allSettled([send(subject, 1), send(`${subject}.scatter`, 2)])
      await entered.promise
      const received = receiver.stats().inMsgs
      const queued = Promise.allSettled([send(subject, 3), send(`${subject}.scatter`, 4)])
      // Confirm that the broker delivered both requests while the handlers were full.
      const deadline = performance.now() + 1500
      while (receiver.stats().inMsgs < received + 2 && performance.now() < deadline) await sleep(5)
      assert.equal(receiver.stats().inMsgs, received + 2)
      assert.deepEqual(active, new Set([1, 2]))

      const closing = Promise.all([client.close(), router.onModuleDestroy()])
      await receiver.flush()
      release.resolve()
      await closing
      assert.deepEqual([...completed].sort(), [1, 2, 3, 4])
      assert.deepEqual(
        await first,
        [1, 2].map((value) => ({ status: "fulfilled", value }))
      )
      assert.deepEqual(
        await queued,
        [3, 4].map((value) => ({ status: "fulfilled", value }))
      )
    } finally {
      release.resolve()
      await Promise.all([client.close(), sender.close()])
    }
  }
)
