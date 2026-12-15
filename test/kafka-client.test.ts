import { test } from "node:test"
import assert from "node:assert/strict"
import { NevoKafkaClient } from "../src/transports/kafka/nevo-kafka.client"
import { JsonCodec } from "../src/common/codec"
import { DlqRouter } from "../src/common/dlq"

// Capture the callback registered with KafkaJS to inspect delivery decisions
// before any subsequent broker message can be resolved.
interface FakeConsumer {
  _eachMessage?: (payload: any) => Promise<void>
  _subscribedTopics: string[]
  _committed: any[]
  connect(): Promise<void>
  disconnect(): Promise<void>
  subscribe(opts: { topic: string }): Promise<void>
  run(opts: { eachMessage: (payload: any) => Promise<void> }): Promise<void>
  commitOffsets(offsets: any[]): Promise<void>
  pause(tp: any): () => void
  resume(tp: any): void
}

function makeFakeConsumer(): FakeConsumer {
  const consumer: FakeConsumer = {
    _eachMessage: undefined,
    _subscribedTopics: [],
    _committed: [],
    async connect() {},
    async disconnect() {},
    async subscribe({ topic }) {
      consumer._subscribedTopics.push(topic)
    },
    async run({ eachMessage }) {
      consumer._eachMessage = eachMessage
    },
    async commitOffsets(offsets) {
      consumer._committed.push(...offsets)
    },
    pause() {
      return () => {}
    },
    resume() {}
  }
  return consumer
}

function makeFakeKafka() {
  const consumers: FakeConsumer[] = []
  return {
    consumers,
    consumer() {
      const c = makeFakeConsumer()
      consumers.push(c)
      return c
    },
    producer() {
      return { async connect() {}, async disconnect() {}, async send() {}, async sendBatch() {} }
    }
  }
}

const SILENT_LOGGER: any = {
  trace() {},
  debug() {},
  info() {},
  warn() {},
  error() {},
  fatal() {},
  child() {
    return SILENT_LOGGER
  }
}

function makeClient(fakeKafka: ReturnType<typeof makeFakeKafka>, codec: JsonCodec, dlq?: DlqRouter): NevoKafkaClient {
  const fakeClientKafka: any = { subscribeToResponseOf() {}, emit() {}, send() {} }
  const client = new NevoKafkaClient(fakeClientKafka, ["svc"], {
    discovery: { enabled: false },
    devtools: false,
    codec,
    logger: SILENT_LOGGER,
    retry: { baseMs: 1, maxMs: 2, jitter: false },
    dlq
  } as any)
  // Swap the real (unconnected) kafkajs instance for our fake so subscribe() builds
  // fake consumers whose eachMessage we can invoke by hand.
  ;(client as any).sharedKafkaForSubs = fakeKafka
  return client
}

function encodeMsg(codec: JsonCodec, method: string, params: any = {}, meta: any = {}): Buffer {
  return Buffer.from(codec.encode({ uuid: "u1", method, params, meta }))
}

function deliver(consumer: FakeConsumer, codec: JsonCodec, offset: string, method = "doit", params: unknown = {}): Promise<void> {
  return consumer._eachMessage!({
    topic: consumer._subscribedTopics[0],
    partition: 0,
    message: { value: encodeMsg(codec, method, params), offset, headers: {} },
    heartbeat: async () => {}
  })
}

for (const sticky of [false, true]) {
  const label = sticky ? "sticky" : "plain"
  test(`${label} subscribe retries nack before committing an exact Kafka offset`, async (t) => {
    const codec = new JsonCodec()
    const fakeKafka = makeFakeKafka()
    const client = makeClient(fakeKafka, codec)
    t.after(() => client.close())
    let attempts = 0
    await client.subscribe("svc", "doit", { ack: true, groupId: sticky ? "group" : undefined }, async (_, ctx) => {
      attempts++
      assert.deepEqual(fakeKafka.consumers[0]._committed, [])
      if (attempts === 1) await ctx.nack!("retry")
      else await ctx.ack()
    })
    const consumer = fakeKafka.consumers[0]
    await deliver(consumer, codec, "9007199254740993")
    assert.equal(attempts, 2)
    assert.deepEqual(consumer._committed, [{ topic: consumer._subscribedTopics[0], partition: 0, offset: "9007199254740994" }])
  })
}

test("sticky subscribe commits once after all matching handlers acknowledge", async (t) => {
  const codec = new JsonCodec()
  const fakeKafka = makeFakeKafka()
  const client = makeClient(fakeKafka, codec)
  t.after(() => client.close())
  const options = { ack: true, groupId: "group" }
  let firstCalls = 0
  await client.subscribe("svc", "doit", options, async (_, ctx) => {
    firstCalls++
    await ctx.ack()
  })
  let secondCalls = 0
  await client.subscribe("svc", "doit", options, async (_, ctx) => {
    secondCalls++
    assert.deepEqual(fakeKafka.consumers[0]._committed, [])
    // An early ack must not survive subsequent failure of the same attempt.
    await ctx.ack()
    if (secondCalls === 1) throw new Error("retry")
  })

  const consumer = fakeKafka.consumers[0]
  await deliver(consumer, codec, "4")
  assert.deepEqual([firstCalls, secondCalls], [1, 2])
  assert.deepEqual(
    consumer._committed.map(({ offset }) => offset),
    ["5"]
  )
})

test("manual ack advances past filtered records but retries a missing acknowledgement", async (t) => {
  const codec = new JsonCodec()
  const fakeKafka = makeFakeKafka()
  const client = makeClient(fakeKafka, codec)
  t.after(() => client.close())
  let attempts = 0
  await client.subscribe("svc", "doit", { ack: true }, async (_, ctx) => {
    if (++attempts > 1) await ctx.ack()
  })
  const consumer = fakeKafka.consumers[0]
  await deliver(consumer, codec, "0", "filtered")
  assert.equal(attempts, 0)
  await deliver(consumer, codec, "1")
  assert.equal(attempts, 2)
  assert.deepEqual(
    consumer._committed.map(({ offset }) => offset),
    ["1", "2"]
  )
})

for (const sinkFails of [false, true]) {
  test(`exhausted delivery ${sinkFails ? "leaves the offset uncommitted on DLQ failure" : "waits for DLQ before committing"}`, async (t) => {
    const codec = new JsonCodec()
    const fakeKafka = makeFakeKafka()
    const sinkEntered = Promise.withResolvers<void>()
    const sinkRelease = Promise.withResolvers<void>()
    const dlq = new DlqRouter({
      sinks: [
        async (entry) => {
          assert.equal(entry.reason, "delivery-exceeded:2")
          sinkEntered.resolve()
          await sinkRelease.promise
          if (sinkFails) throw new Error("DLQ unavailable")
        }
      ]
    })
    const client = makeClient(fakeKafka, codec, dlq)
    t.after(() => client.close())
    await client.subscribe("svc", "doit", { ack: true, maxDeliveryAttempts: 2 }, () => {
      throw new Error("handler failed")
    })
    const consumer = fakeKafka.consumers[0]
    const delivery = deliver(consumer, codec, "0")
    await Promise.race([sinkEntered.promise, delivery])
    assert.deepEqual(consumer._committed, [])
    sinkRelease.resolve()
    if (sinkFails) {
      await assert.rejects(delivery, /DLQ unavailable/)
      assert.deepEqual(consumer._committed, [])
    } else {
      await delivery
      assert.deepEqual(
        consumer._committed.map(({ offset }) => offset),
        ["1"]
      )
    }
  })
}

test("auto commit propagates exhausted delivery if no DLQ sink is configured", async (t) => {
  const codec = new JsonCodec()
  const fakeKafka = makeFakeKafka()
  const client = makeClient(fakeKafka, codec)
  t.after(() => client.close())
  await client.subscribe("svc", "doit", { maxDeliveryAttempts: 1 }, async (_, ctx) => {
    await ctx.nack!("retry me")
  })
  const consumer = fakeKafka.consumers[0]
  await assert.rejects(deliver(consumer, codec, "0"), /enabled DLQ sink/)
  assert.deepEqual(consumer._committed, [])
})
