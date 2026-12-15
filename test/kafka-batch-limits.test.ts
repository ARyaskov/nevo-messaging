import assert from "node:assert/strict"
import { test } from "node:test"
import type { ClientKafka } from "@nestjs/microservices"
import type { ProducerBatch } from "kafkajs"
import { JsonCodec } from "../src/common/codec"
import { PayloadTooLargeError } from "../src/common/errors"
import { NevoKafkaClient } from "../src/transports/kafka/nevo-kafka.client"

for (const compress of [false, true]) {
  test(`Kafka bounds batch requests by record count and encoded bytes (compression ${compress})`, async (t) => {
    const codec = new JsonCodec()
    let encoded = 0
    const client = new NevoKafkaClient({ subscribeToResponseOf() {} } as unknown as ClientKafka, ["svc"], {
      codec: {
        name: codec.name,
        contentType: codec.contentType,
        encode: (value) => {
          encoded++
          return codec.encode(value)
        },
        decode: <T>(value: Uint8Array | string) => codec.decode<T>(value)
      },
      batch: { maxMessages: 3, maxBytes: 800 },
      compression: { enabled: compress, async: true, threshold: 0 },
      devtools: false
    })
    t.after(() => client.close())
    const requests: ProducerBatch[] = []
    Object.assign(client, {
      batchProducer: {
        sendBatch: async (request: ProducerBatch) => {
          if (requests.length === 0) assert.ok(encoded < 20, "publish before encoding every record")
          requests.push(request)
        },
        disconnect: async () => {}
      }
    })
    const items = Array.from({ length: 20 }, (_, i) => ({
      serviceName: "svc",
      method: "add",
      params: { i },
      // Long keys force byte-based packing even when the value is compressed.
      partitionKey: `${i}:${i < 6 ? "short" : "k".repeat(350)}`
    }))
    await client.emitBatch(items)

    const groups = requests.map((request) => request.topicMessages!.flatMap((entry) => entry.messages))
    assert.ok(
      groups.some((group) => group.length === 3),
      "count limit should be exercised"
    )
    assert.ok(
      groups.slice(2).some((group) => group.length === 1),
      "byte limit should split the long-key records"
    )
    for (const group of groups) {
      const bytes = group.reduce((total, message) => {
        const headers = Object.entries(message.headers ?? {})
        const headerBytes = headers.reduce((sum, [key, value]) => sum + Buffer.byteLength(key) + Buffer.byteLength(String(value)), 0)
        return total + Buffer.byteLength(message.key as string) + (message.value as Buffer).byteLength + headerBytes
      }, 0)
      assert.ok(group.length <= 3)
      assert.ok(bytes <= 800, `request bytes ${bytes} exceed configured limit`)
    }
    assert.deepEqual(
      groups.flat().map((message) => message.key),
      items.map((item) => item.partitionKey)
    )
  })
}

test("Kafka rejects a record that exceeds the byte budget without sending that record", async (t) => {
  const client = new NevoKafkaClient({ subscribeToResponseOf() {} } as unknown as ClientKafka, ["svc"], {
    codec: new JsonCodec(),
    batch: { maxBytes: 200 },
    devtools: false
  })
  t.after(() => client.close())
  let batches = 0
  Object.assign(client, {
    batchProducer: {
      sendBatch: async () => {
        batches++
      },
      disconnect: async () => {}
    }
  })
  await assert.rejects(client.emitBatch([{ serviceName: "svc", method: "add", params: "a".repeat(300) }]), PayloadTooLargeError)
  assert.equal(batches, 0)
})
