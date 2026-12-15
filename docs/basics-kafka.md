# Kafka transport

Kafka is the right choice when you need a durable log, partitioned ordering, or integration with an existing Kafka ecosystem.

## Install

```bash
npm install kafkajs
```

Local broker (KRaft mode):

```yaml
services:
  kafka:
    image: apache/kafka:4.0.0
    ports: ["9092:9092"]
    environment:
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_NODE_ID: 1
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

## Client factory

```ts
import { createNevoKafkaClient } from "@riaskov/nevo-messaging"

createNevoKafkaClient(["USER", "INVENTORY"], {
  clientIdPrefix: "order-service",
  groupIdPrefix: "order-consumer",
  kafkaHost: "localhost",        // or KAFKA_HOST env var
  kafkaPort: 9092,               // or KAFKA_PORT env var
  sessionTimeout: 30_000,
  allowAutoTopicCreation: true,
  retryAttempts: 5,
  brokerRetryTimeout: 2_000,
  timeoutMs: 25_000,
  discovery: {
    enabled: true,
    heartbeatIntervalMs: 5_000,
    ttlMs: 15_000
  }
})
```

DI token: `"NEVO_KAFKA_CLIENT"` (exported as `NEVO_KAFKA_CLIENT_TOKEN`).

## Service & controller

Identical shape to NATS — swap the base class and decorator:

```ts
import { KafkaClientBase, NevoKafkaClient, KafkaSignalRouter, Signal } from "@riaskov/nevo-messaging"

class UserService extends KafkaClientBase {
  constructor(@Inject("NEVO_KAFKA_CLIENT") client: NevoKafkaClient) { super(client) }
  async getById(id: bigint) { return { id, name: "Eddie" } }
}

@Controller()
@KafkaSignalRouter([UserService])
export class UserController {
  constructor(@Inject(UserService) private readonly users: UserService) {}

  @Signal("user.getById", "getById", (d) => [d.id])
  getUserById() {}
}
```

## Topic naming

The framework derives topic names automatically from service names: a service called `user` produces and consumes from topic `user-events`. There is no `topicMap` option — topics follow the convention `<lowercase-service-name>-events`.

If you need a different topic name, run kafkajs directly for that path; the framework's signal routing is tied to the `-events` suffix.

## Shared consumer pool

Multiple controllers in the same process share a single consumer per group ID. This avoids rebalance storms when one process exposes many controllers.

## Subscription delivery and dead letters

In manual mode, call `await ctx.ack()` inside the handler after its side effects have settled. The promise records the handler's decision. Kafka commits once after every matching handler returns successfully and has acknowledged the record. Automatic mode lets KafkaJS resolve the offset after successful processing.

A thrown error, `await ctx.nack(reason)`, or missing manual acknowledgement retries the current handler in place, with backoff. `maxDeliveryAttempts` is a subscription option and defaults to three. Subsequent records in that partition wait for a successful delivery or dead-letter write. A restart can replay an uncommitted record and all its handlers, so handlers with side effects should be idempotent.

Pass a `DlqRouter` with an awaited sink to allow the offset to advance after attempts are exhausted. Without an enabled sink, or if a configured sink fails, the consumer callback rejects before resolving that record. A subscriber can disable dead-letter routing on exhaustion with `{ dlq: false }`. Inspect consumer failures and restart or recover the consumer after resolving the underlying issue.

```ts
import { createNevoKafkaClient, DlqRouter } from "@riaskov/nevo-messaging"

createNevoKafkaClient(["USER"], {
  clientIdPrefix: "frontend",
  dlq: new DlqRouter({
    sinks: [async (entry) => {
      await durableDeadLetterStore.push(entry)
    }]
  })
})
```

See [dlq.md](./dlq.md) for sink and store options.

## Batch publication

`emitBatch()` uses sequential producer requests. The client options `batch.maxMessages` and `batch.maxBytes` default to 500 records and 8 MiB per request. The byte limit covers the encoded keys, values and headers. Kafka framing and topic overhead are separate, so keep this limit below the broker's request limit.

Each record may set `partitionKey` to preserve its ordering with other publications on that key. The client retains an encoded window of up to 16 records for asynchronous compression. An oversized record or later producer error rejects the call and can leave earlier requests published. Supply stable per-record idempotency keys if the application retries a batch.

## Authentication

```ts
createNevoKafkaClient(["USER"], {
  clientIdPrefix: "frontend",
  security: {
    sasl: {
      mechanism: "scram-sha-512",
      username: process.env.KAFKA_USER,
      password: process.env.KAFKA_PASS
    },
    ssl: true
  }
})
```

`security` is forwarded to `kafkajs` — see its docs for the full SASL/SSL shape.

## Discovery

Enabled by default — heartbeats publish to `__nevo.discovery`. Capabilities derived from `@Signal` declarations announce automatically. See [discovery.md](./discovery.md).

## Production tips

- Set `groupIdPrefix` per environment (`prod-`, `staging-`)
- Pre-create topics with the partition count you need; auto-creation defaults are rarely correct
- Pair with the [outbox](./outbox.md) for guaranteed delivery after a DB commit
- Enable [OpenTelemetry](./observability.md) — Kafka context propagation works out of the box
- Set `KAFKA_HOST` / `KAFKA_PORT` env vars to avoid baking the broker address into code
