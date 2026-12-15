# Idempotency cache

The idempotency cache stores recent successful results keyed by the caller-provided `idempotencyKey`. When the same key arrives twice the cached reply is returned without re-running the handler.

This makes safe retries possible.

## Real API

```ts
interface IdempotencyOptions {
  enabled?: boolean // default: true
  maxEntries?: number // LRU cap, default: 10000
  ttlMs?: number // entry TTL, default: 300000
}

class LruIdempotencyCache<T = unknown> {
  isEnabled(): boolean
  size(): number
  has(key: string): boolean
  get(key: string): T | undefined
  set(key: string, value: T): void
  clear(): void
}
```

In-memory LRU with TTL. There is also a pluggable `IdempotencyStore<T>` interface (see below) for distributed deployments.

## Enable on a transport client

```ts
createNevoNatsClient(["PAYMENT"], {
  clientIdPrefix: "checkout",
  idempotency: {
    enabled: true,
    ttlMs: 300_000, // 5 minutes
    maxEntries: 50_000
  }
})
```

## Per-call key

```ts
await this.query("payment", "card.charge", { userId, amount }, { idempotencyKey: `charge-${orderId}` })
```

On a cache hit the server returns the completed response. On a miss the server first reserves the key. An identical request that finds the key reserved waits briefly for the response.

The key is propagated end-to-end:

- Clients send it in `meta.idempotencyKey`
- HTTP transport accepts it as the `Idempotency-Key` header

## What gets cached

Only successful replies. Errors are not cached — a retry after an error retries the handler.

## Key derivation

Pass a stable `idempotencyKey` when retries can come from multiple client calls or processes. The client also uses a generated key for automatic retries within a single `query()` call.

## Server-side dedupe and the request lifecycle

The cache is checked on the server before the handler runs, on **both** the live signal-router path (`@NatsSignalRouter`/`@KafkaSignalRouter`/…) and `BaseMessageController`. Only envelopes with `meta.idempotencyKey` enter server-side deduplication. Each transport attempt can have a fresh message UUID while sharing the same idempotency key.

The key includes **caller identity, target service, tenant and versioned method**. Replicas of one target must use the same service name. Distinct services can safely share the store under one prefix.

### Same key, different payload

Params are deliberately _not_ part of the **key**. The key identifies the logical operation, so a retry must collapse onto the same entry even across replicas — folding the payload into the key would turn any serialization difference into a second execution and defeat the guarantee.

Instead the payload's fingerprint is stored _beside_ the entry, so reuse is detected rather than silently replayed. A request that presents a known key with a different payload is answered with `ErrorCode.IDEMPOTENCY_KEY_CONFLICT` and the handler does not run:

```
{ result: "error", error: { code: 20, message: "Idempotency key was already used for a different request payload on pay.charge" } }
```

Returning the first request's response would be worse: a client retrying a 5000-unit charge under the key of a 10-unit one would be told the 10-unit charge succeeded.

The original entry is untouched by a conflict, so a genuine retry — same key, same payload — still replays it.

The fingerprint comes from the request parameters. Built-in distributed stores keep it on both the reservation and the completed response, so they can reject conflicting payloads during execution.

Stored entries are `IdempotencyEnvelope` values (`{ f: fingerprint, v: response }`). A distributed store is therefore typed `IdempotencyStore<IdempotencyEnvelope<MessageResponse>>`.

Both built-in stores reserve keys atomically and check their owner token before storing a reply or releasing a failed reservation. The runtime waits for distributed storage before returning success and publishing the result to local followers. A duplicate that times out waiting receives a retryable `SERVICE_UNAVAILABLE`. A later retry may acquire an expired reservation.

A failed or indeterminate completion write returns retryable `SERVICE_UNAVAILABLE` and leaves the reservation to expire if it is still present. The handler may already have applied its effects. Set the claim TTL above normal execution time. For effects that must survive process pauses, backend failure, or an expired reservation, use a transactional business key or an idempotent external API.

### Upgrading a shared store

The new server key includes the target service and a version marker. Old cache entries expire under their existing TTL and new replicas use the new keys. Coordinate the upgrade across replicas when clients can replay active requests. Use a business key to protect operations whose duplicate protection must survive the upgrade. Redis client wrappers must expose `eval` for the atomic commit and release scripts.

## Interaction with hedging

Share the same `idempotencyKey` across [hedged calls](./hedging.md). For several replicas, configure one shared store. A hedged attempt can return a retryable pending response while the first attempt owns the key.

## Memory

LRU eviction keeps the cache bounded. With `maxEntries: 10000, ttlMs: 60000` and 100 byte average payloads, the cache is ~1 MB.

For long-lived entries the framework already detaches buffer views in place — large payloads stored in the cache don't pin a multi-MB pool slab. (Implementation detail, not user-facing.)

## Distributed store — `IdempotencyStore`

A single-replica LRU is fine for stateful services, but pointless for fleets where the same retry can hit any pod. The `IdempotencyStore<T>` interface lets you swap in a shared backend; ready-to-use Redis and etcd adapters are included.

```ts
interface IdempotencyStore<T = unknown> {
  isEnabled(): boolean
  has(key: string): boolean | Promise<boolean>
  get(key: string): T | undefined | Promise<T | undefined>
  set(key: string, value: T): void | Promise<void>
  claim?(key: string, opts?: { ttlMs?: number; fingerprint?: string }): Promise<{
    acquired: boolean
    token?: string
    existing?: T
    fingerprint?: string
  }>
  commitClaim?(key: string, token: string, value: T): Promise<boolean>
  releaseClaim?(key: string, token: string): Promise<boolean>
  awaitResult?(key: string, opts?: { timeoutMs?: number; pollMs?: number }): Promise<T | undefined>
  delete?(key: string): void | Promise<void>
}
```

### Redis adapter

```ts
import Redis from "ioredis"
import { RedisIdempotencyStore, createNatsMicroservice, type IdempotencyRedisLike } from "@riaskov/nevo-messaging"

// Thin wrapper around your favourite Redis client.
const ioredis = new Redis(process.env.REDIS_URL!)
const client: IdempotencyRedisLike = {
  async get(key) {
    return ioredis.get(key)
  },
  async set(key, value, opts) {
    if (opts.ifNotExists) return ioredis.set(key, value, "PX", opts.ttlMs, "NX")
    return ioredis.set(key, value, "PX", opts.ttlMs)
  },
  async del(key) {
    return ioredis.del(key)
  },
  async eval(script, { keys, arguments: args }) {
    return ioredis.eval(script, keys.length, ...keys, ...args)
  }
}

const store = new RedisIdempotencyStore({
  client,
  enabled: true,
  ttlMs: 5 * 60_000,
  keyPrefix: "myapp:idem:"
})

// Wire it on the server side (handlers reuse cached results across replicas).
// The store is honoured by NevoModule, not by the signal-router decorator or
// `createNatsMicroservice` — that factory only knows `microserviceName`,
// `module`, `port?`, `host?`, `debug?`, `onInit?` and ignores anything else.
@Controller()
@NatsSignalRouter([PaymentService])
export class PaymentController {
  // …@Signal handlers…
}

@Module({
  imports: [NevoModule.forRoot({ idempotencyStore: store })],
  controllers: [PaymentController],
  providers: [PaymentService]
})
export class AppModule {}

// `createNatsMicroservice` just boots the Nest app that hosts the controller:
createNatsMicroservice({
  microserviceName: "payment",
  module: AppModule,
  port: 8090
})
```

- Reads warm an in-process L1 cache. A held reservation has no completed result.
- `claim` uses `SET NX PX`. Both `commitClaim` and `releaseClaim` compare the owner token inside a Redis script.
- Claim failures are fail-closed by default. Explicit `claimErrorPolicy: "open"` permits local execution during an outage. An explicitly configured `readErrorPolicy` also applies to claims unless `claimErrorPolicy` overrides it.
- The default serialization preserves `BigInt` results. Custom encoders must reserve the `nevo:idem:claim:` prefix for internal claim markers.

### etcd adapter (v3.6.12)

Use etcd when the cluster already has a highly available etcd control plane and you want idempotency claims to share the same quorum-backed coordination layer:

```ts
import { Etcd3 } from "etcd3"
import { EtcdIdempotencyStore } from "@riaskov/nevo-messaging"

const client = new Etcd3({
  hosts: process.env.ETCD_ENDPOINTS!.split(",")
})

const store = new EtcdIdempotencyStore({
  client,
  enabled: true,
  ttlMs: 5 * 60_000,
  claimTtlMs: 60_000,
  keyPrefix: "myapp/idem/",
  readErrorPolicy: "closed"
})

@Module({
  imports: [NevoModule.forRoot({ idempotencyStore: store })],
  controllers: [PaymentController],
  providers: [PaymentService]
})
export class AppModule {}
```

Install the peer-optional client with `npm install etcd3`.

The adapter uses etcd v3 transactions and leases.

- The transaction compares the create revision with zero before writing a reservation. Completion and release compare the stored token with the owner token.
- Claims and completed values are attached to server-side leases with keepalive disabled. Expiration follows the etcd cluster's clock.
- Losing claimers revoke their unused lease and poll for the winner's completed value.
- An in-process L1 LRU avoids an etcd round-trip for repeat hits on the same pod.
- `readErrorPolicy` has the same fail-open/fail-closed semantics as the Redis adapter.

Use a dedicated key prefix and an etcd role limited to read/write/delete within that prefix. The adapter targets the stable v3 API; it does not depend on deprecated v2 endpoints.

### Implementing your own store (Memcached, Dynamo, …)

A TTL-based `get` and `set` support read-through caching. To coordinate execution, implement atomic `claim`, `commitClaim` and `releaseClaim`. The owner token must change whenever a reservation is acquired. Commit and release must compare that token in the same atomic operation as the write or deletion. Older adapters without these methods provide weaker guarantees.

## What is _still_ not provided

- **No autoKey config** for deduplicating separate calls. Pass a logical operation key explicitly.
- **No `cacheErrors` option** — only successful results are cached.

## See also

- [replay-protection.md](./replay-protection.md) — rejects duplicate UUIDs (security), not safe-retry caching
- [hedging.md](./hedging.md) — depends on this for safe duplicate calls
- [inbox.md](./inbox.md) — durable consumer-side dedup that survives restarts
