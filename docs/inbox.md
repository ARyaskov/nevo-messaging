# Inbox (consumer-side deduplication)

The inbox is a small wrapper that records every successfully processed message UUID. When a duplicate arrives — because the producer retried, the broker redelivered, or you replayed the DLQ — the inbox short-circuits the handler and returns the cached result.

Pair the inbox with the [outbox](./outbox.md) on the producer side to get **at-least-once** delivery with consumer-side dedup. The delivery guarantee is at-least-once; the projection is exactly-once only when the projection and `markSeen` share one transaction and the store's claim cannot be stolen while the handler runs.

## Real API

```ts
import { Inbox, InMemoryInboxStore, type InboxStore } from "@riaskov/nevo-messaging"

const store: InboxStore = new InMemoryInboxStore()
const inbox = new Inbox({ enabled: true, store })

// Inside a handler:
async function onOrderPlaced(envelope: { uuid: string; payload: OrderPayload }) {
  return inbox.dedupe(envelope.uuid, async () => {
    // your real work — runs at most once per uuid
    await applyProjection(envelope.payload)
    return { ok: true }
  })
}
```

`Inbox.dedupe(uuid, handler, opts?)`:

- Concurrent calls for the same `uuid` are collapsed by an **in-process leader election**: the first caller leads and runs the handler; the rest await its result instead of re-running.
- For cross-process dedup, if the store implements the optional `claim(uuid)` the leader atomically reserves the key (claim-before-execute) so duplicates on _other_ replicas also wait for the winner's result. Stores without `claim()` fall back to the racy `hasSeen` → `getResult` / `markSeen` check-then-act.
- On a hit the stored result is returned and the handler is skipped; otherwise the handler runs and `store.markSeen(uuid, result)` records the outcome.
- `opts.tx` is a **commit wrapper**, not a connection handle: its type is `(commit: (tx?: unknown) => Promise<void>) => Promise<void>`. The inbox calls `opts.tx(commit)` and, inside your wrapper, you run your projection and invoke `commit(tx)` (which performs `markSeen`) — pass your transaction connection as `tx` so stores that support it (e.g. `PgInboxStore`) write the dedup record inside the same transaction as the projection. (This differs from the older `{ tx: connection }` shape.)

## The `InboxStore` interface

```ts
interface InboxStore {
  hasSeen(uuid: string): Promise<boolean>
  markSeen(uuid: string, result?: unknown, opts?: { tx?: unknown; claimToken?: string }): Promise<void>
  getResult(uuid: string): Promise<unknown | undefined>
  // Optional claim-before-execute primitive. The single winner gets
  // `{ acquired: true }` and must run the handler then `markSeen`; losers get the
  // finished result if present, else `{ acquired: false }`. Stores without it fall
  // back to the racy `hasSeen` / `markSeen` check-then-act.
  claim?(uuid: string, opts?: { ttlMs?: number }): Promise<{ acquired: boolean; existing?: unknown; token?: string }>
}
```

The commit wrapper passes its transaction handle to `markSeen`. `Inbox.dedupe` also forwards the claim token from stores that supply one. Callers using `PgInboxStore.claim` directly must pass its returned token as `claimToken` when recording completion.

## Shipped durable stores

The framework **does** ship SQL/Redis inbox stores — you do not have to hand-roll one:

- **`PgInboxStore`** (`src/common/pg-stores.ts`) persists claims and completions. It checks the claim token when recording a result so a former owner cannot commit a projection through the same transaction.
- **`RedisInboxStore`** (`src/common/inbox-redis.ts`) — Redis-backed, implements the optional `claim()` for cross-process leader election, with a `readErrorPolicy` (`"open"` | `"closed"`). Best for high-throughput consumers.

```ts
import { Inbox, PgInboxStore, RedisInboxStore } from "@riaskov/nevo-messaging"

// Postgres
const pgStore = new PgInboxStore({ client: pg /* { query } */, schema: "public" })
await pgStore.migrate()
const inbox = new Inbox({ enabled: true, store: pgStore })

// or Redis
const redisStore = new RedisInboxStore({ client: redisAdapter, ttlMs: 24 * 60 * 60_000 })
const redisInbox = new Inbox({ enabled: true, store: redisStore })
```

See [storage-matrix.md](./storage-matrix.md) for when to pick each.

## Transactional, exactly-once projections

Delivery is **at-least-once**. With `PgInboxStore`, a projection and its completion record can commit exactly once within the retained deduplication window when both writes share one transaction. Pass a commit wrapper as `opts.tx` to `dedupe`. Run the projection, call `commit()` to record completion, then resolve the wrapper after PostgreSQL confirms COMMIT. Local followers receive the result only after the wrapper resolves.

```ts
const client = await pool.connect()
try {
  await client.query("BEGIN")
  const result = await inbox.dedupe(
    env.uuid,
    async () => {
      await applyProjection(client, env.payload) // your write, on the txn connection
      return { ok: true }
    },
    {
      // The inbox invokes this with `commit` on the executing path only;
      // everything — projection, markSeen and COMMIT — happens inside your
      // BEGIN, and the wrapper resolves only after COMMIT so local followers
      // never observe an uncommitted result.
      tx: async (commit) => {
        await commit(client)
        await client.query("COMMIT")
      }
    }
  )
  return result
} catch (e) {
  // A retryable busy/pending claim (thrown as a MessagingError) or a failed
  // COMMIT propagates here; rethrow so the message is redelivered.
  throw e
} finally {
  // Duplicate/cached and follower calls return before opts.tx runs, so the
  // BEGIN above can still be open when we get here. ROLLBACK is a no-op after
  // a successful COMMIT, and this guarantees no client is released into the
  // pool with an open transaction.
  await client.query("ROLLBACK").catch(() => {})
  client.release()
}
```

When a newer worker acquires an expired claim, the former owner's completion fails with a retryable error. Roll back that worker's transaction and let the broker redeliver. The `finally` rollback also covers duplicate hits and followers that return before `opts.tx` runs. Size `claimTtlMs` above the expected handler duration to avoid spare executions. External effects that cannot roll back with the projection require their own idempotency.

Run `PgInboxStore.migrate()` before upgrading consumers. Quiesce workers that use the old claim protocol during the upgrade so all completing workers enforce reservation ownership.

## Difference from the idempotency cache

[Idempotency cache](./idempotency.md) is in-memory, per-process, short-lived. It is the right tool for retries within a few seconds.

The inbox is intended to be durable, shared, and to survive restarts and operator replays. It is appropriate when the projection must be exactly-once for correctness (financial postings, immutable history) — that exactly-once is an application-level requirement you satisfy via the shared-transaction pattern above, not a guarantee the Inbox primitive itself provides.

## Pruning

`InMemoryInboxStore` keeps everything in a map and self-evicts via its LRU/TTL. For durable stores, prune entries older than the producer's retry window.

`PgInboxStore` ships a `prune()` that deletes rows older than its configured `ttlMs` (default 24h) — call it from a daily cron:

```ts
const store = new PgInboxStore({ client: pg, ttlMs: 24 * 60 * 60_000 })
// …later, on a schedule…
const removed = await store.prune()
```

`RedisInboxStore` needs no prune job — each entry carries a Redis TTL (`ttlMs`, default 24h) and expires on its own. If you implement a custom DB-backed store, add an equivalent `DELETE ... WHERE seen_at < now() - retentionWindow`.

A daily prune job is usually plenty. Don't prune more aggressively than the producer's retry window.
