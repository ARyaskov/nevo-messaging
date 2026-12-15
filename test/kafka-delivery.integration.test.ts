import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { setTimeout as sleep } from "node:timers/promises"
import { test } from "node:test"
import type { ClientKafka } from "@nestjs/microservices"
import { Kafka, logLevel } from "kafkajs"
import { JsonCodec } from "../src/common/codec"
import { DEFAULT_SUBSCRIPTION_SUFFIX } from "../src/common/constants"
import { NevoKafkaClient } from "../src/transports/kafka/nevo-kafka.client"

const brokers = process.env["NEVO_TEST_KAFKA_BROKERS"]?.split(",").filter(Boolean) ?? []

test(
  "Kafka retries a failed sticky handler before committing the partition and resumes at the committed offset",
  { skip: brokers.length ? false : "NEVO_TEST_KAFKA_BROKERS is not set", timeout: 45_000 },
  async () => {
    const service = `nevo-test-${randomUUID()}`
    const groupId = service
    const topic = `${service}${DEFAULT_SUBSCRIPTION_SUFFIX}`
    const method = "catalog.updated"
    const kafka = new Kafka({ clientId: service, brokers, logLevel: logLevel.NOTHING })
    const admin = kafka.admin()
    const producer = kafka.producer()
    const codec = new JsonCodec()
    const makeClient = () =>
      new NevoKafkaClient({ subscribeToResponseOf() {}, async close() {} } as unknown as ClientKafka, [service], {
        brokers,
        codec,
        devtools: false,
        retry: { baseMs: 1, maxMs: 2 }
      })
    const publish = async (...ids: number[]) =>
      producer.send({
        topic,
        messages: ids.map((id) => ({
          partition: 0,
          value: Buffer.from(codec.encode({ uuid: String(id), method, params: { id } }))
        }))
      })
    const offset = async () => {
      const offsets = await admin.fetchOffsets({ groupId, topics: [topic] })
      return Number(offsets[0]?.partitions[0]?.offset ?? "-1")
    }
    const waitForOffset = async (expected: number) => {
      const deadline = performance.now() + 7_000
      while (performance.now() < deadline) {
        if ((await offset()) === expected) return
        await sleep(50)
      }
      assert.equal(await offset(), expected)
    }

    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const handledSecond = Promise.withResolvers<void>()
    const handledThird = Promise.withResolvers<void>()
    const options = { groupId, fromBeginning: true, ack: true }
    let client: NevoKafkaClient | undefined
    let topicCreated = false

    try {
      await admin.connect()
      topicCreated = await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] })
      assert.equal(topicCreated, true)
      await producer.connect()

      client = makeClient()
      const firstCalls: number[] = []
      const secondCalls: number[] = []
      await client.subscribe<{ id: number }>(service, method, options, async ({ id }, ctx) => {
        firstCalls.push(id)
        await ctx.ack()
      })
      await client.subscribe<{ id: number }>(service, method, options, async ({ id }, ctx) => {
        secondCalls.push(id)
        if (secondCalls.length === 1) {
          entered.resolve()
          await release.promise
          await ctx.nack!("try again")
          return
        }
        await ctx.ack()
        if (id === 2) handledSecond.resolve()
      })

      await publish(1, 2)
      await Promise.race([
        entered.promise,
        sleep(10_000).then(() => {
          throw new Error("First message was not delivered")
        })
      ])
      assert.ok((await offset()) < 1, "the first handler cannot advance the offset while the second is in progress")
      release.resolve()
      await Promise.race([
        handledSecond.promise,
        sleep(7_000).then(() => {
          throw new Error("Second message was not delivered")
        })
      ])
      assert.deepEqual(firstCalls, [1, 2])
      assert.deepEqual(secondCalls, [1, 1, 2])
      await waitForOffset(2)
      await client.close()

      client = makeClient()
      const afterRestart: number[] = []
      await client.subscribe<{ id: number }>(service, method, options, async ({ id }, ctx) => {
        afterRestart.push(id)
        await ctx.ack()
        if (id === 3) handledThird.resolve()
      })
      await publish(3)
      await Promise.race([
        handledThird.promise,
        sleep(7_000).then(() => {
          throw new Error("Third message was not delivered after restart")
        })
      ])
      await waitForOffset(3)
      assert.deepEqual(afterRestart, [3])
    } finally {
      release.resolve()
      await client?.close().catch(() => {})
      await producer.disconnect().catch(() => {})
      if (topicCreated) {
        await admin.deleteGroups([groupId]).catch(() => {})
        await admin.deleteTopics({ topics: [topic] }).catch(() => {})
      }
      await admin.disconnect().catch(() => {})
    }
  }
)
