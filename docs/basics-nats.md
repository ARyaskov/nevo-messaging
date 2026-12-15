# NATS transport

NATS is the lowest-latency and simplest transport. It is the recommended default for most setups.

## Why NATS

- Single binary broker, runs anywhere
- Sub-millisecond request/response under load
- Subject namespace — no topic provisioning needed
- JetStream for durable streams via the separate JetStream API

Ordinary `query` and `emit` calls use `<service>-events`. Routers join a queue
group named after that subject by default, so one replica handles a delivery.
Set the same `queueGroup` on every replica if you override it. Use
`requestMany` for scatter/gather via `<service>-events.scatter`; every listening
replica can reply. Use `{ legacySubject: true }` with older scatter/gather
routers during migration. Upgrade older replicas together before relying on
single-replica delivery, because old plain subscriptions still receive RPCs.

## Install

```bash
# nats.js v3 — runtime entry point plus the core types/helpers it transitively pulls in.
npm install @nats-io/transport-node @nats-io/nats-core
# Only if you use JetStream:
npm install @nats-io/jetstream
```

Run a broker locally:

```bash
docker run --rm -p 4222:4222 nats:2 -js
```

`-js` enables JetStream.

## Client factory

```ts
import { createNevoNatsClient } from "@riaskov/nevo-messaging"

createNevoNatsClient(["USER", "COORDINATOR"], {
  clientIdPrefix: "user",
  servers: ["nats://127.0.0.1:4222"],
  reconnect: {
    enabled: true,
    timeWaitMs: 5_000,
    maxAttempts: -1,        // infinite
    jitterMs: 100,
    jitterTlsMs: 500,
    waitOnFirstConnect: true,
    lazyConnect: true       // connect on first use, not at factory time
  },
  jetstream: { enabled: false },

  // Slow-consumer detection on subscriptions
  subscribeMaxPending: 1024,
  subscribeOnSlow: ({ subject, pending }) => {
    console.warn(`subscriber falling behind on ${subject}: ${pending} pending`)
  }
})
```

DI token: `"NEVO_NATS_CLIENT"` (exported as `NEVO_NATS_CLIENT_TOKEN`).

## Service

```ts
import { Injectable, Inject } from "@nestjs/common"
import { NatsClientBase, NevoNatsClient } from "@riaskov/nevo-messaging"

@Injectable()
export class UserService extends NatsClientBase {
  constructor(@Inject("NEVO_NATS_CLIENT") client: NevoNatsClient) {
    super(client)
  }

  async getById(id: bigint) {
    return { id, name: "Alice" }
  }
}
```

## Controller

```ts
import { Controller, Inject } from "@nestjs/common"
import { NatsSignalRouter, Signal } from "@riaskov/nevo-messaging"

@Controller()
@NatsSignalRouter([UserService])
export class UserController {
  constructor(@Inject(UserService) private readonly users: UserService) {}

  @Signal("user.getById", "getById", (d) => [d.id])
  getById() {}
}
```

## Module

```ts
import { Module } from "@nestjs/common"
import { NevoModule, createNevoNatsClient } from "@riaskov/nevo-messaging"

@Module({
  imports: [NevoModule.forRoot({ serviceName: "user" })],
  controllers: [UserController],
  providers: [
    UserService,
    createNevoNatsClient(["COORDINATOR"], { clientIdPrefix: "user", servers: ["nats://127.0.0.1:4222"] })
  ]
})
export class AppModule {}
```

`NevoModule.forRoot` is required — it binds every signal-router controller. ACL, idempotency, rate limits and other request-processing options go there, not on `@NatsSignalRouter`.

## Bootstrap

```ts
import { createNatsMicroservice } from "@riaskov/nevo-messaging"
import { AppModule } from "./app.module"

createNatsMicroservice({
  microserviceName: "user",
  module: AppModule,
  port: 8086
})
```

## Subjects & wildcards

Pub/sub messages travel on method-scoped subjects: `publish("user", "user.updated", …)` goes to `user-events.sub.user.updated`, and `subscribe("user", "user.updated", …)` subscribes to exactly that subject — NATS filters server-side, so subscribers no longer receive (and discard) the whole service stream. The `@vN` version suffix is stripped from the subject; a subscriber of the base method receives every version.

NATS wildcards `*` (one token) and `>` (rest) work natively in the method position, and an empty method subscribes to everything the service publishes:

```ts
await this.subscribe("user", "user.*", {}, (msg) => { ... })   // user.created, user.updated, …
await this.subscribe("user", "", {}, (msg) => { ... })          // every published method
await this.subscribeWildcard("orders.>", (msg, ctx) => { ... }) // raw subject pattern
```

> **Upgrading from ≤2.4:** publishers and subscribers must run the same version — older peers used the bare `<service>-events.sub` subject. JetStream streams capturing pub/sub traffic need their subject filter widened to `<service>-events.sub.>`.

## Durable consumers (JetStream)

`this.subscribe(...)` creates a Core NATS subscription. Its context has no-op `ack` and `nack` methods. The subscription rejects `ack: true` and `durableKey`. Use the JetStream API for durable consumers. `groupId` maps to a NATS queue group.

For at-least-once delivery with real acknowledgement use the JetStream helper (`getJetStreamHelper(nc)`): `ensureStream`, `ensureConsumer`, `pullSubscribe`, whose context exposes `ack()`, `nack(delayMs?)`, `term()` and `working()`. See [capability-matrix.md](./capability-matrix.md#nats--the-most-capable-transport).

New consumers created by the helper use explicit acknowledgement. Existing consumers retain their broker-side acknowledgement policy. Check that policy before relying on manual acknowledgement for an existing durable consumer.

JetStream unsubscribe stops pulling and waits for the current handler to finish. Set `shutdownTimeoutMs` on `pullSubscribe()` to change the 30-second wait. The NATS signal router supports the same setting for draining accepted requests. When a router and JetStream consumers share a Nevo NATS client connection, client shutdown waits for their drains before closing that connection.

## Reconnect behavior

The driver listens for `disconnect`, `reconnect`, and `error` events. Pending subscriptions are re-armed on reconnect. With `reconnect.maxAttempts: -1` the client retries forever; positive values cap attempts.

`reconnect.lazyConnect: true` defers the initial connection until the first call, which is useful when constructing the client in a unit test that doesn't have a broker.

## Connection multiplexing

The signal router decorator accepts a `reuseClient: true` option — when multiple controllers in the same process need a NATS connection, they share one underlying `NatsConnection`:

```ts
@NatsSignalRouter([UserService], { reuseClient: true })
```

## Slow-consumer detection

`subscribeMaxPending` plus `subscribeOnSlow` surface lagging subscribers before they fall over:

```ts
createNevoNatsClient(["USER"], {
  clientIdPrefix: "user",
  servers: ["nats://nats:4222"],
  subscribeMaxPending: 2048,
  subscribeOnSlow: ({ subject, pending }) => {
    logger.warn({ subject, pending }, "slow consumer detected")
  }
})
```

The callback fires whenever pending crosses the limit; combine with [adaptive](./adaptive.md) or pause-based [backpressure](./backpressure.md).

## Production tips

- Run NATS in cluster mode (3+ nodes) for HA
- Enable JetStream for any subscription that requires durability
- Use `subscribeMaxPending` + `subscribeOnSlow` to surface lag early
- Set `clientIdPrefix` to a stable name — metric labels use it
- Combine with [graceful shutdown](./graceful-shutdown.md) so the service drains in-flight messages on SIGTERM
