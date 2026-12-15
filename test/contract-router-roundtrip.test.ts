import "reflect-metadata"
import { test } from "node:test"
import assert from "node:assert/strict"
import ts from "typescript"
import { z } from "zod"
import { HttpSignalRouter } from "../src/transports/http/http.signal-router.decorator"
import { Signal } from "../src/signal.decorator"
import { bindSignalRouterForTesting } from "../src/signal-router.utils"
import { generateContractModule } from "../src/cli/generate"
import { ErrorCode } from "../src/common/error-code"

test("a decorated controller publishes both schemas and generates a compilable versioned client", async () => {
  class Service {
    lookup() {
      return 7
    }
  }
  class Controller {
    service = new Service()
    route() {}
  }
  const method = Object.getOwnPropertyDescriptor(Controller.prototype, "route")!
  for (const [version, schema] of [
    ["v1", z.string()],
    ["v2", z.number()]
  ] as const) {
    Signal("lookup", "lookup", { version, schema, resultSchema: z.string() })(Controller.prototype, "route", method)
  }
  HttpSignalRouter(Service, { serviceName: "directory" })(Controller)
  bindSignalRouterForTesting(Controller, { validateResults: true, devtools: false })
  const c = new Controller() as any
  const contract = (await c.handleSignalMessage({ method: "nevo.contract", params: {}, uuid: "describe" })).params.result
  assert.equal(contract.methods.length, 2)
  assert.equal(contract.methods[0].resultSchema.shape.type, "string")
  const invalid = await c.handleSignalMessage({ method: "lookup@v2", params: 12, uuid: "bad" })
  assert.equal(invalid.params.error.code, ErrorCode.INTERNAL)
  contract.methods.push({ ...contract.methods[0], signalName: "save", paramsSchema: { kind: "class-validator", className: "SaveDto" } })
  const code =
    generateContractModule(contract) +
    `
 declare const client: DirectoryClient
 const reply: Promise<string> = client.query("directory","lookup@v2",7)
 client.query("directory","lookup","name")
 // @ts-expect-error v2 requires a number
 client.query("directory","lookup@v2","name")
 `
  const opts: ts.CompilerOptions = {
    noEmit: true,
    strict: true,
    skipLibCheck: true,
    types: [],
    target: ts.ScriptTarget.ES2024,
    module: ts.ModuleKind.CommonJS,
    paths: { "@riaskov/nevo-messaging": [process.cwd() + "/src/typed-client.ts"] }
  }
  const host = ts.createCompilerHost(opts)
  const file = process.cwd() + "/generated-contract.ts"
  const original = host.getSourceFile.bind(host)
  host.getSourceFile = (path, ...args) => (path === file ? ts.createSourceFile(path, code, opts.target!) : original(path, ...args))
  const program = ts.createProgram([file], opts, host)
  assert.deepEqual(
    ts.getPreEmitDiagnostics(program).map((d) => ts.flattenDiagnosticMessageText(d.messageText, " ")),
    []
  )
})
