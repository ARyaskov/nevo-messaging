import "reflect-metadata"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { setTimeout as sleep } from "node:timers/promises"
import { ClientKafka } from "@nestjs/microservices"
import { Kafka, logLevel } from "kafkajs"
import { JsonCodec } from "../../src/common/codec"
import { DEFAULT_SUBSCRIPTION_SUFFIX } from "../../src/common/constants"
import { Outbox } from "../../src/common/outbox"
import { PgOutboxStore, type PgClient } from "../../src/common/pg-stores"
import { disposeNevoRouter } from "../../src/router-runtime"
import { Signal } from "../../src/signal.decorator"
import { bindNevoRouter } from "../../src/signal-router.utils"
import { NevoKafkaClient } from "../../src/transports/kafka/nevo-kafka.client"
import { NatsSignalRouter } from "../../src/transports/nats/nats.signal-router.decorator"
import { NevoNatsClient } from "../../src/transports/nats/nevo-nats.client"
import { RPC_OPTIONS, verifyMessage, type BenchMessage } from "./local"
import type { Workload } from "./measure"

class Deliveries {
  private readonly pending = new Map<number, ReturnType<typeof Promise.withResolvers<void>>>()
  delivered = 0
  unexpected = 0

  constructor(private readonly body: string) {}

  async send(index: number, publish: (message: BenchMessage) => Promise<unknown>): Promise<void> {
    const delivery = Promise.withResolvers<void>()
    this.pending.set(index, delivery)
    const timer = setTimeout(() => delivery.reject(new Error(`No delivery received for message ${index}`)), RPC_OPTIONS.timeoutMs)
    try {
      await Promise.all([Promise.resolve().then(() => publish({ id: index, body: this.body })), delivery.promise])
    } finally {
      clearTimeout(timer)
      this.pending.delete(index)
    }
  }

  receive(message: BenchMessage): void {
    const waiter = this.pending.get(message.id)
    if (!waiter) {
      this.unexpected++
      return
    }
    this.pending.delete(message.id)
    try {
      verifyMessage(message, message.id, this.body)
      this.delivered++
      waiter.resolve()
    } catch (err) {
      waiter.reject(err)
    }
  }
}

export async function natsWorkload(url: string, body: string, concurrency: number): Promise<Workload> {
  const service = `nevo-benchmark-${randomUUID()}`
  const codec = new JsonCodec()
  const client = await NevoNatsClient.create([service], {
    ...RPC_OPTIONS,
    codec,
    servers: [url],
    reconnect: { enabled: false, waitOnFirstConnect: false }
  })
  class Echo {
    echo(params: BenchMessage): BenchMessage {
      return params
    }
  }
  class Controller {
    readonly echoService = new Echo()
    readonly __nevoNatsUniversalClient = client

    declare onModuleInit: () => Promise<void>
    declare onModuleDestroy: () => Promise<void>

    echo(): void {}
  }
  Signal("echo", "echo")(Controller.prototype, "echo", Object.getOwnPropertyDescriptor(Controller.prototype, "echo")!)
  NatsSignalRouter(Echo, { serviceName: service, codec, concurrency })(Controller)
  bindNevoRouter(Controller, { devtools: false })
  const controller = new Controller()
  const close = async () => {
    await controller.onModuleDestroy()
    await disposeNevoRouter(Controller)
    await client.close()
  }
  try {
    await controller.onModuleInit()
    await (await client.ensureConnection()).flush()
  } catch (err) {
    await close()
    throw err
  }
  return {
    async run(index) {
      verifyMessage(await client.query<BenchMessage>(service, "echo", { id: index, body }), index, body)
    },
    close
  }
}

export async function kafkaWorkload(brokers: string[], body: string): Promise<Workload> {
  const service = `nevo-benchmark-${randomUUID()}`
  const topic = `${service}${DEFAULT_SUBSCRIPTION_SUFFIX}`
  const kafka = new Kafka({ clientId: service, brokers, logLevel: logLevel.ERROR, retry: { retries: 0 } })
  const admin = kafka.admin()
  const producer = new ClientKafka({ client: { clientId: service, brokers }, producerOnlyMode: true })
  const client = new NevoKafkaClient(producer, [service], { ...RPC_OPTIONS, brokers, codec: new JsonCodec(), serviceName: service })
  const groupId = service
  let createdTopic = false
  let subscribed = false
  const close = async () => {
    await client.close()
    try {
      if (subscribed) await admin.deleteGroups([groupId])
    } finally {
      try {
        if (createdTopic) await admin.deleteTopics({ topics: [topic] })
      } finally {
        await admin.disconnect()
      }
    }
  }
  const deliveries = new Deliveries(body)
  try {
    await admin.connect()
    createdTopic = await admin.createTopics({
      topics: [{ topic, numPartitions: 4, replicationFactor: 1, configEntries: [{ name: "max.message.bytes", value: "4194304" }] }]
    })
    assert.ok(createdTopic, "benchmark topic must be isolated")
    await producer.connect()
    await client.subscribe<BenchMessage>(service, "echo", { groupId, fromBeginning: true, ack: true }, async (message, context) => {
      await context.ack()
      deliveries.receive(message)
    })
    subscribed = true
  } catch (err) {
    await close()
    throw err
  }
  let consumerLag = 0
  return {
    run: (index) => deliveries.send(index, (message) => client.publish(service, "echo", message)),
    async verify() {
      const offsets = await admin.fetchTopicOffsets(topic)
      const deadline = performance.now() + 5_000
      do {
        const committed = (await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions
        consumerLag = offsets.reduce((sum, offset) => {
          const match = committed.find((item) => item.partition === offset.partition)
          return sum + Number(BigInt(offset.high) - BigInt(match?.offset !== undefined && match.offset !== "-1" ? match.offset : "0"))
        }, 0)
        if (consumerLag === 0) break
        await sleep(25)
      } while (performance.now() < deadline)
      assert.equal(consumerLag, 0, "published records did not all reach a committed offset")
      assert.equal(deliveries.unexpected, 0, "unexpected duplicate delivery")
    },
    diagnostics: () => ({ deliveredWithWarmup: deliveries.delivered, consumerLagAfterDrain: consumerLag }),
    close
  }
}

export async function pgOutboxWorkload(url: string, body: string, ordered: boolean): Promise<Workload> {
  const { Pool } = require("pg")
  const pool = new Pool({ connectionString: url, max: 16 })
  const table = `benchmark_outbox_${randomUUID().replaceAll("-", "")}`
  const schema = `benchmark_${randomUUID().replaceAll("-", "")}`
  let queries = 0
  const db: PgClient = {
    query(sql, args) {
      queries++
      return pool.query(sql, args)
    }
  }
  const store = new PgOutboxStore({ client: db, schema, table })
  const deliveries = new Deliveries(body)
  const outbox = new Outbox(
    store,
    {
      async emit(_svc, _method, params) {
        deliveries.receive(params as BenchMessage)
      },
      async emitBatch(items) {
        for (const item of items) deliveries.receive(item.params as BenchMessage)
      }
    },
    { intervalMs: 10 }
  )
  const close = async () => {
    outbox.stop()
    try {
      await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
    } finally {
      await pool.end()
    }
  }
  try {
    await pool.query(`CREATE SCHEMA "${schema}"`)
    await store.migrate()
  } catch (err) {
    await close()
    throw err
  }
  queries = 0
  outbox.start()
  return {
    run: (index) => deliveries.send(index, (message) => outbox.enqueue("bench", "echo", message, ordered ? { partitionKey: "hot" } : undefined)),
    async verify() {
      outbox.stop()
      await outbox.flushOnce()
      // Older relays can still be finalizing the last batch after stop().
      const statuses = `SELECT status, COUNT(*)::int AS count FROM "${schema}"."${table}" GROUP BY status`
      const deadline = performance.now() + 5_000
      let result = await pool.query(statuses)
      while (result.rows.some((row: { status: string }) => row.status === "pending") && performance.now() < deadline) {
        await sleep(10)
        result = await pool.query(statuses)
      }
      assert.deepEqual(result.rows, [{ status: "published", count: deliveries.delivered }])
      assert.equal(deliveries.unexpected, 0, "one outbox record was relayed multiple times")
    },
    diagnostics: () => ({ deliveredWithWarmup: deliveries.delivered, sqlStatementsWithWarmup: queries }),
    close
  }
}
