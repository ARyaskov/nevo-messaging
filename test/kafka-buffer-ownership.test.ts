import assert from "node:assert/strict"
import { test } from "node:test"
import type { ClientKafka } from "@nestjs/microservices"
import { of } from "rxjs"
import { ClientRuntime } from "../src/common/client-runtime"
import { JsonCodec, MessagePackCodec } from "../src/common/codec"
import { NevoKafkaClient } from "../src/transports/kafka/nevo-kafka.client"

for (const codec of [new JsonCodec(), new MessagePackCodec()]) {
  test(`Kafka forwards the owned ${codec.name} payload without copying the byte range`, async (t) => {
    let sent: Buffer | undefined
    const client = new NevoKafkaClient(
      {
        subscribeToResponseOf() {},
        emit(_topic: string, { value }: { value: Buffer }) {
          sent = value
          return of(undefined)
        }
      } as unknown as ClientKafka,
      ["svc"],
      { codec, devtools: false }
    )
    t.after(() => client.close())
    const runtime = Reflect.get(client, "runtime") as ClientRuntime
    const originalEncode = runtime.encodeSync.bind(runtime)
    let encoded: Uint8Array | undefined
    t.mock.method(runtime, "encodeSync", (...args: Parameters<ClientRuntime["encodeSync"]>) => {
      const request = originalEncode(...args)
      encoded = request.payload
      return request
    })

    await client.emit("svc", "add", { id: 7 })
    assert.ok(sent && encoded)
    assert.equal(sent.buffer, encoded.buffer)
    assert.equal(sent.byteOffset, encoded.byteOffset)
    assert.equal(sent.byteLength, encoded.byteLength)
    assert.deepEqual(codec.decode<{ params: unknown }>(sent).params, { id: 7 })
  })
}

test("Kafka copies bytes from custom encoders that reuse their output buffer", async (t) => {
  const codec = new JsonCodec()
  const scratch = Buffer.alloc(4096)
  const sent: Buffer[] = []
  const client = new NevoKafkaClient(
    {
      subscribeToResponseOf() {},
      emit(_topic: string, { value }: { value: Buffer }) {
        sent.push(value)
        return of(undefined)
      }
    } as unknown as ClientKafka,
    ["svc"],
    {
      codec: {
        name: codec.name,
        contentType: codec.contentType,
        encode(value: unknown): Uint8Array {
          const encoded = codec.encode(value)
          scratch.set(encoded, 7)
          return scratch.subarray(7, 7 + encoded.length)
        },
        decode: <T>(data: Uint8Array | string): T => codec.decode<T>(data)
      },
      devtools: false
    }
  )
  t.after(() => client.close())

  await client.emit("svc", "add", { id: 7 })
  await client.emit("svc", "add", { id: 8 })

  assert.deepEqual(
    sent.map((value) => codec.decode<{ params: unknown }>(value).params),
    [{ id: 7 }, { id: 8 }]
  )
  for (const value of sent) assert.notEqual(value.buffer, scratch.buffer)
})
