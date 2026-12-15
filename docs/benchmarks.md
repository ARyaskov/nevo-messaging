# Nevo Messaging benchmarks

Run the short smoke test after installing the project's locked dependencies.

```sh
node --import tsx scripts/benchmark/index.ts --smoke
```

The smoke run completes 12 measured operations after four warmup calls for each workload. It verifies responses and output shapes. Use a longer run for performance comparisons.

```sh
node --import tsx scripts/benchmark/index.ts --matrix --cases=json,messagepack,gzip,gzip-workers --duration-ms=1000
node --import tsx scripts/benchmark/index.ts --cases=http1,http2,nats --sizes=1024,16384 --concurrency=1,32,128 --duration-ms=30000
```

The default matrix uses payload bodies of 128 B, 1 KiB, 16 KiB, 64 KiB, and 1 MiB at 1, 8, 32, 128, and 512 simultaneous operations. Override the sizes and concurrency with comma-separated values. Use `--iterations` for a fixed operation count or `--duration-ms` to stop admitting operations after a time budget and let pending requests settle. Use `--warmup` to set warmup calls per measurement. Testing the largest bodies with hundreds of simultaneous operations can require substantial memory.

| Workload | Measured operation |
| --- | --- |
| `json`, `messagepack` | Encode and decode the same deterministic message using the production codec. |
| `gzip`, `gzip-workers` | Compress and decompress using async zlib or the library worker pool. Both cases use a threshold of one byte to exercise the requested path. |
| `inbox-hit`, `inbox-miss`, `inbox-concurrent` | Reuse a completed result, execute a fresh key, or submit two calls for one key to the public in-memory Inbox. Each duplicate pair counts as one operation. |
| `http1`, `http2` | Perform an RPC with the public client and validate the response from a local cleartext echo server. The report also counts connections. |
| `nats` | Perform a real broker RPC with `NevoNatsClient` and `NatsSignalRouter`. |
| `kafka` | Publish through the public client, receive through its subscriber, and verify committed offsets after the measurement. |
| `pg-outbox`, `pg-outbox-ordered` | Enqueue into PostgreSQL and wait for the relay to call the local publisher. The ordered case uses a single hot key. Both verify final statuses and report SQL statement counts. |

## Broker and database workloads

Set `NEVO_TEST_NATS_URL`, `NEVO_TEST_KAFKA_BROKERS` (a comma-separated list), and `NEVO_TEST_PG_URL` for the required infrastructure. The CLI includes configured services automatically. Selecting an unavailable workload explicitly fails. The test resources use unique names. Kafka needs permission to create and delete a topic and consumer group. PostgreSQL needs permission to create and drop a schema. Use disposable services. NATS must allow messages larger than the maximum body plus the Nevo envelope when running the full matrix.

```sh
node --import tsx scripts/benchmark/index.ts --smoke --cases=nats,kafka,pg-outbox,pg-outbox-ordered
```

## Reading the output

Standard output contains newline-delimited JSON with environment settings and a record per successful scenario. Each record reports completed operations per second, latency p50/p95/p99 and maximum, RSS and heap samples, event-loop delay, and observed garbage collection. Short cases may have no event-loop delay samples. Peak memory fields are sampled every 20 ms and may miss brief spikes. Use the duration mode to observe memory and GC over time.

The measured latency includes the public operation and response verification inside the same process. Warmup, service startup, and post-run checks are outside the measured interval. Transport diagnostics that include warmup are marked accordingly. PostgreSQL statement counts also include the final drain. Kafka lag is checked after the workload drains. HTTP uses direct loopback and PostgreSQL outbox uses a local publisher, so these workloads measure only those paths. Throughput uses a closed loop at fixed concurrency and does not represent an independent arrival rate.

Keep the same payload, concurrency, iteration or time budget, Node version, machine, broker configuration, and revision information when comparing runs. Capture results in separate processes for cleaner memory comparisons across workloads. Use the smoke test to catch broken paths and compare performance through repeated longer runs in a stable environment.
