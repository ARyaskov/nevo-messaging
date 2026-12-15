import "reflect-metadata"
import { createRequire } from "node:module"
import { MessagingError } from "./errors"
import { ErrorCode } from "./error-code"

const nodeRequire = createRequire(__filename)

export const SCHEMA_METADATA_KEY = "nevo:schema"

export interface SchemaValidator<T = unknown> {
  parse(input: unknown): T
}

export interface SchemaLike {
  parse?: (input: unknown) => unknown
  safeParse?: (input: unknown) => { success: boolean; data?: unknown; error?: unknown }
  validate?: (input: unknown) => unknown
}

// Adapters are pure wrappers, so one per schema object is enough.
const validatorCache = new WeakMap<object, SchemaValidator | null>()

export function toValidator(schema: unknown): SchemaValidator | null {
  if (!schema) return null
  if (typeof schema === "object" || typeof schema === "function") {
    const key = schema as object
    const cached = validatorCache.get(key)
    if (cached !== undefined) return cached
    const built = buildValidator(schema)
    validatorCache.set(key, built)
    return built
  }
  return buildValidator(schema)
}

function buildValidator(schema: unknown): SchemaValidator | null {
  const s = schema as SchemaLike

  if (typeof s.parse === "function") {
    return { parse: (input) => (s.parse as (...args: unknown[]) => unknown).call(s, input) }
  }
  if (typeof s.safeParse === "function") {
    return {
      parse: (input) => {
        const result = (s.safeParse as (...args: unknown[]) => any).call(s, input)
        if (!result.success) {
          throw new MessagingError(ErrorCode.VALIDATION_FAILED, {
            message: "Schema validation failed",
            errors: serializeZodIssues(result.error)
          })
        }
        return result.data
      }
    }
  }
  if (typeof s.validate === "function") {
    return { parse: (input) => (s.validate as (...args: unknown[]) => unknown).call(s, input) }
  }
  if (typeof schema === "function") {
    const Ctor = schema as new () => unknown
    return classValidatorAdapter(Ctor)
  }
  return null
}

let classValidatorModules: { validateSync: any; plainToInstance: any } | null | undefined

function loadClassValidator(): { validateSync: any; plainToInstance: any } | null {
  if (classValidatorModules !== undefined) return classValidatorModules
  try {
    classValidatorModules = {
      validateSync: nodeRequire("class-validator").validateSync,
      plainToInstance: nodeRequire("class-transformer").plainToInstance
    }
  } catch {
    classValidatorModules = null
  }
  return classValidatorModules
}

function classValidatorAdapter(Ctor: new () => unknown): SchemaValidator | null {
  const mods = loadClassValidator()
  if (!mods) return null
  const { validateSync, plainToInstance } = mods
  return {
    parse: (input) => {
      const instance = plainToInstance(Ctor, input)
      const errors = validateSync(instance as object)
      if (errors.length) {
        throw new MessagingError(ErrorCode.VALIDATION_FAILED, {
          message: "Validation failed",
          errors: errors.map((e: any) => ({ property: e.property, constraints: e.constraints }))
        })
      }
      return instance
    }
  }
}

function serializeZodIssues(err: unknown): unknown {
  if (!err) return err
  if (typeof err === "object" && err !== null && "issues" in (err as object)) {
    return (err as any).issues
  }
  return err
}

/** Validate the final public value without exposing internal validation errors. */
export function validateResult(schema: unknown, value: unknown): void {
  if (!schema) return
  const validator = toValidator(schema)
  if (!validator) throw new MessagingError(ErrorCode.INTERNAL, { message: "Unsupported result schema", retryable: false })
  try {
    validator.parse(value)
  } catch {
    throw new MessagingError(ErrorCode.INTERNAL, { message: "Result schema validation failed", retryable: false })
  }
}

export function Schema(schema: unknown): MethodDecorator {
  return (target, propertyKey) => {
    const ctorOrTarget: any = (target as any).constructor ?? target
    const own = Reflect.getOwnMetadata(SCHEMA_METADATA_KEY, ctorOrTarget) as Map<string, unknown> | undefined
    const inherited = Reflect.getMetadata(SCHEMA_METADATA_KEY, ctorOrTarget) as Map<string, unknown> | undefined
    const existing = new Map<string, unknown>(own ?? inherited)
    existing.set(propertyKey as string, schema)
    Reflect.defineMetadata(SCHEMA_METADATA_KEY, existing, ctorOrTarget)
  }
}

export function getSchemaFor(target: any, propertyKey: string): unknown | undefined {
  const ctorOrTarget: any = target?.constructor ?? target
  const map = Reflect.getMetadata(SCHEMA_METADATA_KEY, ctorOrTarget) as Map<string, unknown> | undefined
  return map?.get(propertyKey)
}
