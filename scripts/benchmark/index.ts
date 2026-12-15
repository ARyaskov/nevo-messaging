import { availableParallelism, release } from "node:os"
import { parseArgs } from "node:util"
import { setDefaultLogger, type NevoLogger } from "../../src/common/logger"
import { codecWorkload, compressionWorkload, dedupWorkload, httpWorkload, makePayload } from "./local"
import { measure, type RunLimit, type Workload } from "./measure"
import { kafkaWorkload, natsWorkload, pgOutboxWorkload } from "./services"

const localCases = ["json", "messagepack", "gzip", "gzip-workers", "inbox-hit", "inbox-miss", "inbox-concurrent", "http1", "http2"] as const
const externalCases = {
  nats: "NEVO_TEST_NATS_URL",
  kafka: "NEVO_TEST_KAFKA_BROKERS",
  "pg-outbox": "NEVO_TEST_PG_URL",
  "pg-outbox-ordered": "NEVO_TEST_PG_URL"
} as const
type CaseName = (typeof localCases)[number] | keyof typeof externalCases

const caseNames = new Set<string>([...localCases, ...Object.keys(externalCases)])
const matrixSizes = [128, 1_024, 16_384, 65_536, 1_048_576]
const matrixConcurrency = [1, 8, 32, 128, 512]

const help = `Usage: node --import tsx scripts/benchmark/index.ts [--smoke | --matrix]
  --cases=LIST          Comma-separated workloads (${[...caseNames].join(", ")})
  --sizes=BYTES          Comma-separated payload sizes in bytes
  --concurrency=LIST     Comma-separated numbers of operations in flight
  --warmup=N            Warmup operations per scenario
  --iterations=N        Fixed measured operation count per scenario
  --duration-ms=N       Admit work for N milliseconds, then await outstanding operations
  --help                Show usage
`

function positiveInteger(value: string, flag: string, max = Number.MAX_SAFE_INTEGER): number {
  const parsed = Number(value)
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(parsed) || parsed < 1 || parsed > max) {
    throw new Error(`${flag} requires an integer between 1 and ${max}`)
  }
  return parsed
}

function integerList(value: string, flag: string, max: number): number[] {
  return [...new Set(value.split(",").map((item) => positiveInteger(item.trim(), flag, max)))]
}

export function parsePlan(args: string[], env: NodeJS.ProcessEnv = process.env) {
  const { values } = parseArgs({
    args,
    options: {
      smoke: { type: "boolean" },
      matrix: { type: "boolean" },
      cases: { type: "string" },
      sizes: { type: "string" },
      concurrency: { type: "string" },
      warmup: { type: "string" },
      iterations: { type: "string" },
      "duration-ms": { type: "string" },
      help: { type: "boolean" }
    }
  })
  if (values.help) return null
  if (values.matrix && values.smoke) throw new Error("Choose either --smoke or --matrix")
  if (values.iterations && values["duration-ms"]) throw new Error("Choose either --iterations or --duration-ms")

  const allExternal = Object.keys(externalCases) as Array<keyof typeof externalCases>
  const configuredExternal = allExternal.filter((name) => env[externalCases[name]])
  const cases = values.cases ? [...new Set(values.cases.split(",").map((entry) => entry.trim()))] : [...localCases, ...configuredExternal]
  for (const name of cases) {
    if (!caseNames.has(name)) throw new Error(`Unknown workload: ${name}`)
    if (name in externalCases && !env[externalCases[name as keyof typeof externalCases]]) {
      throw new Error(`The ${name} workload requires ${externalCases[name as keyof typeof externalCases]}`)
    }
  }
  const sizes = values.sizes ? integerList(values.sizes, "--sizes", 1_048_576) : values.matrix ? matrixSizes : [128]
  const concurrency = values.concurrency ? integerList(values.concurrency, "--concurrency", 512) : values.matrix ? matrixConcurrency : [4]
  const limit: RunLimit = values["duration-ms"]
    ? { durationMs: positiveInteger(values["duration-ms"], "--duration-ms") }
    : { iterations: positiveInteger(values.iterations ?? (values.matrix ? "1000" : "12"), "--iterations") }
  const warmup = values.warmup === "0" ? 0 : positiveInteger(values.warmup ?? (values.matrix ? "100" : "4"), "--warmup")
  return {
    cases: cases as CaseName[],
    missingExternal: allExternal.filter((name) => !configuredExternal.includes(name)),
    sizes,
    concurrency,
    limit,
    warmup
  }
}

async function prepare(name: CaseName, body: string, concurrency: number, env: NodeJS.ProcessEnv): Promise<Workload> {
  switch (name) {
    case "json":
    case "messagepack":
      return codecWorkload(name, body)
    case "gzip":
    case "gzip-workers":
      return compressionWorkload(body, name === "gzip-workers")
    case "http1":
    case "http2":
      return httpWorkload(name, body, concurrency)
    case "inbox-hit":
    case "inbox-miss":
    case "inbox-concurrent":
      return dedupWorkload(name, body)
    case "nats":
      return natsWorkload(env.NEVO_TEST_NATS_URL!, body, concurrency)
    case "kafka":
      return kafkaWorkload(
        env
          .NEVO_TEST_KAFKA_BROKERS!.split(",")
          .map((broker) => broker.trim())
          .filter(Boolean),
        body
      )
    case "pg-outbox":
    case "pg-outbox-ordered":
      return pgOutboxWorkload(env.NEVO_TEST_PG_URL!, body, name === "pg-outbox-ordered")
  }
}

// Keep library logs out of newline-delimited JSON measurement output.
const logToStderr: NevoLogger["warn"] = (event, message) => console.error(message ?? (typeof event === "string" ? event : JSON.stringify(event)))
const benchmarkLogger: NevoLogger = {
  trace() {},
  debug() {},
  info() {},
  warn: logToStderr,
  error: logToStderr,
  fatal: logToStderr,
  child() {
    return this
  },
  isLevelEnabled: (level) => level === "warn" || level === "error" || level === "fatal"
}

async function main(args: string[], env: NodeJS.ProcessEnv = process.env): Promise<void> {
  const plan = parsePlan(args, env)
  if (!plan) {
    process.stdout.write(help)
    return
  }
  setDefaultLogger(benchmarkLogger)
  process.env.KAFKAJS_LOG_LEVEL ??= "NOTHING"
  const write = (record: object) => process.stdout.write(`${JSON.stringify(record)}\n`)
  write({
    type: "environment",
    node: process.version,
    platform: process.platform,
    arch: process.arch,
    osRelease: release(),
    parallelism: availableParallelism(),
    ...plan
  })
  for (const name of plan.cases) {
    for (const payloadBytes of plan.sizes) {
      const body = makePayload(payloadBytes)
      for (const concurrency of plan.concurrency) {
        const workload = await prepare(name, body, concurrency, env)
        try {
          const result = await measure(workload, concurrency, plan.limit, plan.warmup)
          await workload.verify?.()
          write({ type: "measurement", workload: name, payloadBytes, concurrency, ...result, diagnostics: workload.diagnostics?.() })
        } finally {
          await workload.close?.()
        }
      }
    }
  }
}

if (require.main === module) {
  main(process.argv.slice(2)).catch((err: unknown) => {
    console.error(err)
    process.exitCode = 1
  })
}
