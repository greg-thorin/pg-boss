import { expect } from 'vitest'
import pg from 'pg'
import * as helper from './testHelper.ts'
import { ctx } from './hooks.ts'
import { delay } from '../src/tools.ts'
import { PgBoss, TestClock } from '../src/index.ts'
import type { Job } from '../src/types.ts'

interface Counts {
  fetches: number
  empty: number
  restores: number
  deferredLookups: number
}

// Counts the statements pg-boss runs for one queue: claims (every fetch statement ends in the claim
// UPDATE that increments retry_count), restores, and next-deferred-job lookups.
function countStatements (boss: PgBoss, queue: string): Counts {
  const db = boss.getDb() as { executeSql: (text: string, values?: unknown[]) => Promise<any> }
  const executeSql = db.executeSql.bind(db)
  const counts: Counts = { fetches: 0, empty: 0, restores: 0, deferredLookups: 0 }

  db.executeSql = async (text: string, values?: unknown[]) => {
    const ours = text.includes(`'${queue}'`) || values?.[0] === queue
    const fetch = ours && text.includes('retry_count = CASE WHEN started_on IS NOT NULL THEN retry_count + 1')

    if (fetch) counts.fetches++
    if (ours && text.includes('started_on = NULL') && text.includes('upsert_by_key = NULL')) counts.restores++
    if (ours && text.includes('ORDER BY start_after ASC')) counts.deferredLookups++

    try {
      const result = await executeSql(text, values)
      if (fetch && !(result?.rows ?? []).some((row: any) => row.id != null)) counts.empty++
      return result
    } catch (err) {
      if (fetch) counts.empty++
      throw err
    }
  }

  return counts
}

function gate () {
  let open!: () => void
  const opened = new Promise<void>(resolve => { open = resolve })
  return { opened, open }
}

async function activeJobs (boss: PgBoss, queue: string): Promise<{ id: string, priority: number, singleton_key: string | null, group_id: string | null }[]> {
  const { rows } = await boss.getDb().executeSql(
    `SELECT id, priority, singleton_key, group_id FROM ${ctx.schema}.job WHERE name = $1 AND state = 'active'`,
    [queue]
  )
  return rows
}

describe('sharedFetch', function () {
  it('sharedFetch must be a boolean', async function () {
    ctx.boss = await helper.start(ctx.bossConfig)

    // @ts-expect-error
    await expect(ctx.boss.work(ctx.schema, { sharedFetch: 'yes' }, async () => {})).rejects.toThrow('sharedFetch must be a boolean')
  })

  it('an idle queue costs one fetch per polling interval instead of one per worker', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock, noDefault: true })

    const off = `${ctx.schema}_off`
    const on = `${ctx.schema}_on`
    await ctx.boss.createQueue(off)
    await ctx.boss.createQueue(on)

    const offCounts = countStatements(ctx.boss, off)
    const onCounts = countStatements(ctx.boss, on)

    await ctx.boss.work(off, { localConcurrency: 5, pollingIntervalSeconds: 1, sharedFetch: false }, async () => {})
    await ctx.boss.work(on, { localConcurrency: 5, pollingIntervalSeconds: 1, sharedFetch: true }, async () => {})

    for (let i = 0; i < 10; i++) {
      await clock.tick(1000)
    }

    // The first fetch at work() and one per interval after it.
    expect(offCounts.fetches).toBe(5 * 11)
    expect(onCounts.fetches).toBe(11)
    expect(onCounts.empty).toBe(11)
  })

  it('a backlog drains at the same pace with one fetch per round instead of one per worker', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock, noDefault: true })

    const off = `${ctx.schema}_off`
    const on = `${ctx.schema}_on`
    await ctx.boss.createQueue(off)
    await ctx.boss.createQueue(on)
    await ctx.boss.insert(off, Array.from({ length: 50 }, () => ({})))
    await ctx.boss.insert(on, Array.from({ length: 50 }, () => ({})))

    const offCounts = countStatements(ctx.boss, off)
    const onCounts = countStatements(ctx.boss, on)
    const handled = { [off]: [] as number[], [on]: [] as number[] }
    let ticks = 0

    await ctx.boss.work(off, { localConcurrency: 5, pollingIntervalSeconds: 1, sharedFetch: false }, async ([job]) => { handled[off].push(ticks); return job.id })
    await ctx.boss.work(on, { localConcurrency: 5, pollingIntervalSeconds: 1, sharedFetch: true }, async ([job]) => { handled[on].push(ticks); return job.id })

    while ((handled[off].length < 50 || handled[on].length < 50) && ticks < 30) {
      await clock.tick(1000)
      ticks++
    }

    expect(handled[off]).toHaveLength(50)
    expect(handled[on]).toHaveLength(50)

    // Five jobs per interval either way. Without SKIP LOCKED, separate workers can collide on a row
    // and fall behind, which one statement for all of them does not.
    if (helper.isDistributed) {
      expect(Math.max(...handled[on])).toBeLessThanOrEqual(Math.max(...handled[off]))
    } else {
      expect(handled[on]).toEqual(handled[off])
    }

    expect(offCounts.fetches).toBeGreaterThanOrEqual(50)
    expect(onCounts.fetches).toBeLessThanOrEqual(11)
    expect(onCounts.empty).toBeLessThanOrEqual(1)
  })

  helper.describeListenNotify('with LISTEN/NOTIFY', function () {
    it('a NOTIFY costs one fetch instead of one per worker', async function () {
      ctx.boss = await helper.start({ ...ctx.bossConfig, useListenNotify: true, noDefault: true })

      const off = `${ctx.schema}_off`
      const on = `${ctx.schema}_on`
      await ctx.boss.createQueue(off, { notify: true })
      await ctx.boss.createQueue(on, { notify: true })

      const offCounts = countStatements(ctx.boss, off)
      const onCounts = countStatements(ctx.boss, on)
      const done = { [off]: 0, [on]: 0 }

      await ctx.boss.work(off, { localConcurrency: 5, sharedFetch: false }, async () => { done[off]++ })
      await ctx.boss.work(on, { localConcurrency: 5, sharedFetch: true }, async () => { done[on]++ })

      // Let the first fetch at work() finish.
      await delay(300)

      const startOff = offCounts.fetches
      const startOn = onCounts.fetches

      for (let i = 1; i <= 10; i++) {
        await ctx.boss.send(off)
        await ctx.boss.send(on)
        await helper.until(() => done[off] === i && done[on] === i)
        await delay(50)
      }

      expect(offCounts.fetches - startOff).toBeGreaterThanOrEqual(40)
      expect(onCounts.fetches - startOn).toBe(10)
      expect(onCounts.empty).toBe(1)
    })

    it('the workers a round served share one next-deferred-job lookup', async function () {
      ctx.boss = await helper.start({ ...ctx.bossConfig, useListenNotify: true, noDefault: true })

      const queue = ctx.schema
      await ctx.boss.createQueue(queue, { notify: true })

      const counts = countStatements(ctx.boss, queue)
      let done = 0

      await ctx.boss.work(queue, { localConcurrency: 5, sharedFetch: true }, async () => { done++ })
      await helper.until(() => counts.deferredLookups > 0)
      await delay(200)

      expect(counts.fetches).toBe(1)
      expect(counts.deferredLookups).toBe(1)

      // A job due in a second wakes every worker at once, for one fetch.
      await ctx.boss.send(queue, {}, { startAfter: 1 })
      await helper.until(() => done === 1, 5000)

      expect(counts.fetches).toBeLessThanOrEqual(3)
    })
  })

  it('claims no more jobs than there are free workers to run them', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    const release = gate()
    const seen: string[] = []

    await ctx.boss.insert(queue, Array.from({ length: 10 }, () => ({})))

    const workId = await ctx.boss.work(queue, { localConcurrency: 3, pollingIntervalSeconds: 0.5, sharedFetch: true }, async ([job]) => {
      seen.push(job.id)
      await release.opened
    })

    await helper.until(() => seen.length === 3)

    // Polls and wakes while every worker is busy claim nothing.
    for (const worker of ctx.boss.getWipData()) ctx.boss.notifyWorker(worker.id)
    await delay(1200)

    expect(await activeJobs(ctx.boss, queue)).toHaveLength(3)
    expect(seen).toHaveLength(3)

    release.open()
    await helper.until(() => seen.length === 10)
    expect(new Set(seen).size).toBe(10)

    await ctx.boss.offWork(queue, { id: workId })
  })

  it('splits a round into batches of batchSize, one per worker', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    const release = gate()
    const batches: Job<unknown>[][] = []

    await ctx.boss.insert(queue, Array.from({ length: 7 }, () => ({})))

    await ctx.boss.work(queue, { localConcurrency: 3, batchSize: 3, pollingIntervalSeconds: 0.5, sharedFetch: true }, async (jobs) => {
      batches.push(jobs)
      await release.opened
    })

    await helper.until(() => batches.length === 3)

    expect(batches.map(batch => batch.length).sort()).toEqual([1, 3, 3])
    expect(new Set(batches.flat().map(job => job.id)).size).toBe(7)

    release.open()
  })

  helper.itPglite('loses and repeats no job across two instances sharing a queue', async function () {
    const config = { ...ctx.bossConfig, pollingIntervalSeconds: 0.5 }
    ctx.boss = await helper.start(config)
    const second = await helper.start({ ...config, noDefault: true })
    const queue = ctx.schema
    const handled: string[] = []

    try {
      await ctx.boss.insert(queue, Array.from({ length: 300 }, (_, i) => ({ data: { i } })))

      const handler = async (jobs: Job<object>[]) => {
        for (const job of jobs) handled.push(job.id)
        await delay(5)
      }

      await ctx.boss.work(queue, { localConcurrency: 4, batchSize: 3, burstWhenBatchFull: true, sharedFetch: true }, handler)
      await second.work(queue, { localConcurrency: 4, batchSize: 3, burstWhenBatchFull: true, sharedFetch: true }, handler)

      await helper.until(() => handled.length >= 300, 20000)
      await delay(300)

      expect(handled).toHaveLength(300)
      expect(new Set(handled).size).toBe(300)
      expect(await helper.countJobs(ctx.schema, 'job', "name = $1 AND state = 'completed'", [queue])).toBe(300)
    } finally {
      await second.stop({ timeout: 2000 })
    }
  })

  it('a round claims the highest priorities first, within minPriority', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })
    const all = `${ctx.schema}_all`
    const high = `${ctx.schema}_high`
    const release = gate()

    for (const queue of [all, high]) {
      await ctx.boss.createQueue(queue)
      for (const priority of [1, 6, 2, 5, 3, 4]) {
        await ctx.boss.send(queue, null, { priority })
      }
    }

    await ctx.boss.work(all, { localConcurrency: 3, sharedFetch: true }, async () => { await release.opened })
    await ctx.boss.work(high, { localConcurrency: 3, minPriority: 5, sharedFetch: true }, async () => { await release.opened })

    await helper.until(async () => (await activeJobs(ctx.boss!, all)).length === 3 && (await activeJobs(ctx.boss!, high)).length === 2)

    expect((await activeJobs(ctx.boss, all)).map(job => job.priority).sort()).toEqual([4, 5, 6])
    expect((await activeJobs(ctx.boss, high)).map(job => job.priority).sort()).toEqual([5, 6])

    release.open()
  })

  for (const policy of ['singleton', 'stately'] as const) {
    it(`a ${policy} queue fills every free worker with a different key`, async function () {
      ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })
      const queue = ctx.schema
      const release = gate()

      await ctx.boss.createQueue(queue, { policy })

      for (const key of ['a', 'a', 'b', 'c']) {
        await ctx.boss.send(queue, null, { singletonKey: key })
      }

      const counts = countStatements(ctx.boss, queue)

      await ctx.boss.work(queue, { localConcurrency: 3, pollingIntervalSeconds: 30, sharedFetch: true }, async () => { await release.opened })

      await helper.until(async () => (await activeJobs(ctx.boss!, queue)).length === 3)

      expect((await activeJobs(ctx.boss, queue)).map(job => job.singleton_key).sort()).toEqual(['a', 'b', 'c'])
      // On singleton, one statement claims a and b and the next claims c. stately keeps one job per
      // key and state, so its second a was never created.
      expect(counts.fetches).toBe(policy === 'singleton' ? 2 : 1)

      release.open()
    })
  }

  it('a key_strict_fifo queue claims one job per key in one round', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })
    const queue = ctx.schema
    const release = gate()

    await ctx.boss.createQueue(queue, { policy: 'key_strict_fifo' })

    for (const key of ['a', 'a', 'b', 'b', 'c']) {
      await ctx.boss.send(queue, null, { singletonKey: key })
    }

    await ctx.boss.work(queue, { localConcurrency: 4, pollingIntervalSeconds: 30, sharedFetch: true }, async () => { await release.opened })

    await helper.until(async () => (await activeJobs(ctx.boss!, queue)).length === 3)
    await delay(300)

    expect((await activeJobs(ctx.boss, queue)).map(job => job.singleton_key).sort()).toEqual(['a', 'b', 'c'])

    release.open()
  })

  helper.itPglite('a key another process claims at the same moment costs only the worker that collided on it', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig, noDefault: true })
    const queue = ctx.schema
    const handled: (string | null)[] = []

    await ctx.boss.createQueue(queue, { policy: 'singleton' })

    const a1 = await ctx.boss.send(queue, null, { singletonKey: 'a' })
    await ctx.boss.send(queue, null, { singletonKey: 'a' })
    await ctx.boss.send(queue, null, { singletonKey: 'b' })
    await ctx.boss.send(queue, null, { singletonKey: 'c' })

    // Another process claims a1 and has not committed yet. The round skips the locked a1, takes a2,
    // and waits on a's unique index until that claim commits.
    const client = new pg.Client(helper.getConnectionString())
    await client.connect()

    try {
      await client.query('BEGIN')
      await client.query(`UPDATE ${ctx.schema}.job SET state = 'active', started_on = now() WHERE name = $1 AND id = $2`, [queue, a1])

      const counts = countStatements(ctx.boss, queue)

      await ctx.boss.work(queue, { localConcurrency: 3, includeMetadata: true, pollingIntervalSeconds: 30, sharedFetch: true }, async ([job]) => {
        handled.push(job.singletonKey)
      })

      // Read from another connection: pg_stat_activity holds one snapshot for a whole transaction,
      // and it cuts a query's text short, which the fetch statement outruns.
      await helper.until(async () => {
        const { rows } = await ctx.boss!.getDb().executeSql(
          "SELECT count(*)::int as count FROM pg_stat_activity WHERE wait_event_type IS NOT NULL AND state = 'active' AND query LIKE $1",
          [`%${ctx.schema}.job%`]
        )
        return rows[0].count > 0
      })

      await client.query('COMMIT')

      // b and c go out in the same round rather than at the next poll, 30 seconds away.
      await helper.until(() => handled.length === 2, 3000)

      expect(handled.sort()).toEqual(['b', 'c'])
      expect(counts.fetches).toBeGreaterThanOrEqual(3)
    } finally {
      await client.end()
    }
  })

  it('a round under groupConcurrency keeps every group at its limit and fills the other workers', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    const release = gate()

    // g1's backlog fills the first statement's batch, and only one of it can run. g2 waits behind it.
    for (const group of ['g1', 'g1', 'g1', 'g1', 'g2', 'g2']) {
      await ctx.boss.send(queue, null, { group: { id: group } })
    }

    await ctx.boss.work(queue, { localConcurrency: 4, groupConcurrency: 1, pollingIntervalSeconds: 30, sharedFetch: true }, async () => { await release.opened })

    await helper.until(async () => (await activeJobs(ctx.boss!, queue)).length === 2)
    await delay(300)

    expect((await activeJobs(ctx.boss, queue)).map(job => job.group_id).sort()).toEqual(['g1', 'g2'])

    release.open()
  })

  it('a round under localGroupConcurrency claims one worker at a time and restores nothing', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    const release = gate()

    for (const group of ['g1', 'g1', 'g1', 'g2', 'g2', 'g2']) {
      await ctx.boss.send(queue, null, { group: { id: group } })
    }
    await ctx.boss.send(queue)
    await ctx.boss.send(queue)

    const counts = countStatements(ctx.boss, queue)

    await ctx.boss.work(queue, { localConcurrency: 4, localGroupConcurrency: 1, pollingIntervalSeconds: 30, sharedFetch: true }, async () => { await release.opened })

    await helper.until(async () => (await activeJobs(ctx.boss!, queue)).length === 4)
    await delay(300)

    const active = (await activeJobs(ctx.boss, queue)).map(job => job.group_id ?? 'none').sort()

    expect(active).toEqual(['g1', 'g2', 'none', 'none'])
    expect(counts.restores).toBe(0)
    expect(counts.fetches).toBe(4)

    release.open()
  })

  it('a failed shared fetch is reported once by each worker that asked, and the next round runs on schedule', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock })
    const queue = ctx.schema
    const errors: any[] = []
    const counts = countStatements(ctx.boss, queue)
    const db = ctx.boss.getDb() as { executeSql: (text: string, values?: unknown[]) => Promise<any> }
    const executeSql = db.executeSql.bind(db)
    let failures = 1

    db.executeSql = async (text: string, values?: unknown[]) => {
      if (failures > 0 && text.includes(`'${queue}'`) && text.includes('retry_count = CASE WHEN started_on IS NOT NULL')) {
        failures--
        throw new Error('fetch failed')
      }
      return executeSql(text, values)
    }

    ctx.boss.on('error', err => errors.push(err))

    await ctx.boss.work(queue, { localConcurrency: 3, pollingIntervalSeconds: 1, sharedFetch: true }, async () => {})
    await clock.tick(0)

    const ids = ctx.boss.getWipData().map(worker => worker.id)

    expect(errors).toHaveLength(3)
    expect(errors.map(err => err.worker).sort()).toEqual([...ids].sort())

    for (const err of errors) {
      expect(err.message.match(/Worker: /g)).toHaveLength(1)
      expect(err.message).toContain(err.worker)
    }

    // The three workers retry together after one interval, as each would on its own.
    await clock.tick(1000)
    expect(counts.fetches).toBe(1)
    expect(errors).toHaveLength(3)
  })

  it('offWork() by one worker id stops that worker and the others keep fetching for themselves', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock })
    const queue = ctx.schema
    const release = gate()
    const seen: string[] = []

    await ctx.boss.work(queue, { localConcurrency: 3, pollingIntervalSeconds: 1, sharedFetch: true }, async ([job]) => {
      seen.push(job.id)
      await release.opened
    })

    await clock.tick(0)

    // Not the first worker: its id is the work id, which stops them all.
    const other = ctx.boss.getWipData().find(worker => worker.id !== worker.workId)!
    await ctx.boss.offWork(queue, { id: other.id })

    expect(ctx.boss.getWipData()).toHaveLength(2)

    await ctx.boss.insert(queue, Array.from({ length: 5 }, () => ({})))
    await clock.tick(1000)

    expect(seen).toHaveLength(2)
    expect(await activeJobs(ctx.boss, queue)).toHaveLength(2)

    release.open()
  })

  it('offWork() leaves no timer and no fetch behind', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock })
    const queue = ctx.schema
    const counts = countStatements(ctx.boss, queue)

    await ctx.boss.work(queue, { localConcurrency: 4, pollingIntervalSeconds: 1, sharedFetch: true }, async () => {})
    await clock.tick(1000)

    const fetches = counts.fetches
    await ctx.boss.offWork(queue)

    await clock.tick(5000)

    expect(counts.fetches).toBe(fetches)
    expect(ctx.boss.getWipData()).toHaveLength(0)
  })

  it('stop() is prompt while the shared fetch sleeps', async function () {
    const boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema

    await boss.work(queue, { localConcurrency: 4, pollingIntervalSeconds: 30, sharedFetch: true }, async () => {})
    await delay(200)

    const started = Date.now()
    await boss.stop({ graceful: true, timeout: 5000 })

    expect(Date.now() - started).toBeLessThan(2000)
  })

  it('drain() handles every job with a shared fetch', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    const handled: string[] = []

    await ctx.boss.insert(queue, Array.from({ length: 25 }, () => ({})))

    await ctx.boss.work(queue, { localConcurrency: 4, pollingIntervalSeconds: 30, sharedFetch: true }, async ([job]) => {
      handled.push(job.id)
      if (handled.length <= 3) await ctx.boss!.send(queue)
    })

    const result = await ctx.boss.drain(queue, { timeoutSeconds: 10 })

    expect(result.timedOut).toBe(false)
    expect(result.processed).toBe(28)
    expect(new Set(handled).size).toBe(28)
  })

  it('burstWhenBatchFull keeps every worker of a shared fetch busy while batches come back full', async function () {
    ctx.boss = await helper.start({ ...ctx.bossConfig })
    const queue = ctx.schema
    let handled = 0

    await ctx.boss.insert(queue, Array.from({ length: 60 }, () => ({})))

    await ctx.boss.work(queue, { localConcurrency: 3, batchSize: 4, burstWhenBatchFull: true, pollingIntervalSeconds: 30, sharedFetch: true }, async (jobs) => {
      handled += jobs.length
    })

    await helper.until(() => handled === 60, 5000)
  })

  it('localConcurrency 1 with sharedFetch fetches as it does without it', async function () {
    const clock = new TestClock()
    ctx.boss = await helper.start({ ...ctx.bossConfig, clock, __test__share_single_worker: false } as any)
    const queue = ctx.schema
    const counts = countStatements(ctx.boss, queue)

    await ctx.boss.work(queue, { pollingIntervalSeconds: 1, sharedFetch: true }, async () => {})

    for (let i = 0; i < 3; i++) await clock.tick(1000)

    expect(counts.fetches).toBe(4)
  })
})
