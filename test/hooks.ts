import { beforeAll, beforeEach, afterEach, expect } from 'vitest'
import * as helper from './testHelper.ts'
import { assertTruthy } from './testHelper.ts'
import type { ResolvedConstructorOptions } from '../src/types.ts'
import { PgBoss } from '../src/index.ts'
import crypto from 'node:crypto'

// SHARED_FETCH=true runs the suite with sharedFetch on for every work() call that does not set it.
// SHARED_FETCH=always also runs a work() call at localConcurrency 1 through the shared fetch.
const sharedFetch = process.env.SHARED_FETCH === 'true' || process.env.SHARED_FETCH === 'always'

if (sharedFetch) {
  const work = PgBoss.prototype.work as (this: PgBoss, ...args: any[]) => Promise<string>

  PgBoss.prototype.work = function (this: PgBoss, name: string, ...args: any[]) {
    if (args.length === 1) return work.call(this, name, { sharedFetch: true }, args[0])

    const [options, ...rest] = args
    const forced = options && typeof options === 'object' && !Array.isArray(options) ? { sharedFetch: true, ...options } : options

    return work.call(this, name, forced, ...rest)
  } as PgBoss['work']
}

export interface TestContext {
  boss?: PgBoss
  bossConfig: ResolvedConstructorOptions & { schema: string }
  schema: string
}

// Shared test context - each test file gets its own module scope in vitest
export const ctx: TestContext = {
  boss: undefined,
  bossConfig: {} as ResolvedConstructorOptions & { schema: string },
  schema: ''
}

// Track current test info for schema generation
let currentTestFile: string = ''
let currentTestName: string = ''

export function setCurrentTest (file: string, name: string): void {
  currentTestFile = file
  currentTestName = name
}

function getTestKey (): string {
  return currentTestFile + currentTestName
}

const sha1 = (value: string): string => crypto.createHash('sha1').update(value).digest('hex')

beforeAll(async () => {
  await helper.init()
})

beforeEach(async (context) => {
  // Use vitest's task info for unique schema generation
  const testFile = context.task.file?.name || 'unknown'
  const testName = context.task.name || 'unknown'
  currentTestFile = testFile
  currentTestName = testName

  const testKey = getTestKey()
  const schema = `pgboss${sha1(testKey)}`

  const config = helper.getConfig({ schema })
  assertTruthy(config.schema)
  console.log(`      ${testName} (schema: ${config.schema})...`)
  await helper.dropSchema(config.schema)

  ctx.bossConfig = config as ResolvedConstructorOptions & { schema: string }
  if (process.env.SHARED_FETCH === 'always') ctx.bossConfig.__test__share_single_worker = true
  ctx.schema = config.schema
  ctx.boss = undefined
})

afterEach(async (context) => {
  const { boss } = ctx

  if (boss) {
    await boss.stop({ timeout: 2000 })
  }

  // Only drop schema if test passed
  const state = context.task.result?.state
  if (state === 'pass') {
    await helper.dropSchema(ctx.schema)
  }
})

// Re-export expect for convenience
export { expect }
