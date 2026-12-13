import type { AbortablePromise } from './tools.ts'
import type * as types from './types.ts'
import type { WorkerPacer } from './worker.ts'

// How a round claims for the workers in it.
// - together: one statement for every worker in the round.
// - sweep: as together, and a statement that served some of them is followed by another for the rest.
//   For fetches that can come back short while jobs are still waiting: a singleton or stately key
//   claims one job however many it has waiting, and a group claims up to its limit.
// - one: one statement per worker, in turn, each one seeing what the previous claimed. For
//   localGroupConcurrency, whose counts only this process keeps.
export type RoundMode = 'together' | 'sweep' | 'one'

export interface DispatcherFetch<T> {
  // Claims up to `limit` jobs in one statement. Calls onCollision when that statement hit a unique
  // violation. `handedOut` holds the jobs this round already gave to workers. The workers have not
  // started them yet, so in-memory counts don't include them.
  (limit: number, onCollision: () => void, handedOut: readonly types.Job<T>[]): Promise<types.Job<T>[]>
}

interface DispatcherOptions<T> {
  batchSize: number
  clock: types.Clock
  fetch: DispatcherFetch<T>
  mode: () => RoundMode
  isStopping: (workerId: string) => boolean
}

interface Request<T> {
  workerId: string
  resolve: (jobs: types.Job<T>[]) => void
  reject: (err: unknown) => void
}

interface Sleep {
  timer: types.ClockTimer
  waiters: Set<() => void>
}

/**
 * The fetch the workers of one work() call share under `sharedFetch`.
 *
 * Each worker keeps its own loop and asks for jobs when it is free and due, as it would fetch on its
 * own. Requests that arrive together become one round, and a round claims at most `batchSize` jobs
 * for each worker in it and hands them out as soon as its statement returns. A request that arrives
 * while a round runs waits for it and joins the next one. Workers a round served sleep on one timer,
 * because they share the round's start and so their due time.
 */
class Dispatcher<T> implements WorkerPacer {
  readonly #batchSize: number
  readonly #clock: types.Clock
  readonly #fetch: DispatcherFetch<T>
  readonly #mode: () => RoundMode
  readonly #isStopping: (workerId: string) => boolean
  #pending: Request<T>[] = []
  #scheduled: ReturnType<typeof setImmediate> | null = null
  #running = false
  #startedAt = new Map<string, number>()
  #sleeps = new Map<number, Sleep>()

  constructor ({ batchSize, clock, fetch, mode, isStopping }: DispatcherOptions<T>) {
    this.#batchSize = batchSize
    this.#clock = clock
    this.#fetch = fetch
    this.#mode = mode
    this.#isStopping = isStopping
  }

  request (workerId: string): Promise<types.Job<T>[]> {
    return new Promise((resolve, reject) => {
      this.#pending.push({ workerId, resolve, reject })
      this.#schedule()
    })
  }

  startedAt (workerId: string): number | undefined {
    return this.#startedAt.get(workerId)
  }

  forget (workerId: string): void {
    this.#startedAt.delete(workerId)
  }

  delay (dueAt: number): AbortablePromise<void> {
    let sleep = this.#sleeps.get(dueAt)

    if (!sleep) {
      const timer = this.#clock.setTimeout(() => this.#wake(dueAt), Math.max(0, dueAt - Date.now()))
      sleep = { timer, waiters: new Set() }
      this.#sleeps.set(dueAt, sleep)
    }

    const waiters = sleep.waiters
    let release!: () => void
    const promise = new Promise<void>(resolve => { release = resolve }) as AbortablePromise<void>

    waiters.add(release)

    promise.abort = () => {
      if (!waiters.delete(release)) return

      release()

      if (waiters.size === 0 && this.#sleeps.get(dueAt)?.waiters === waiters) {
        this.#clock.clearTimeout(sleep.timer)
        this.#sleeps.delete(dueAt)
      }
    }

    return promise
  }

  #wake (dueAt: number) {
    const sleep = this.#sleeps.get(dueAt)

    if (!sleep) return

    this.#sleeps.delete(dueAt)

    for (const release of sleep.waiters) release()
  }

  // Waits for the next macrotask, so every worker woken by one event (a NOTIFY, a shared timer, a
  // drain) has asked before the round starts.
  #schedule () {
    if (this.#running || this.#scheduled || this.#pending.length === 0) return

    this.#scheduled = setImmediate(() => {
      this.#scheduled = null
      this.#run()
    })
  }

  // Starts the waiting round now. work() calls it once its workers have started, since each asks
  // for its first jobs as it starts, and the first fetch then goes out within work() as it does
  // without a shared fetch.
  flush () {
    if (!this.#scheduled) return

    clearImmediate(this.#scheduled)
    this.#scheduled = null
    this.#run()
  }

  async #run () {
    const requests = this.#pending
    this.#pending = []
    this.#running = true

    try {
      await this.#round(requests)
    } finally {
      this.#running = false
      this.#schedule()
    }
  }

  async #round (requests: Request<T>[]) {
    const startedAt = Date.now()

    for (const request of requests) {
      this.#startedAt.set(request.workerId, startedAt)
    }

    const handedOut: types.Job<T>[] = []
    let waiting = requests
    let collided = false

    while (true) {
      // A worker stopped while it waited fetches nothing, as a stopping worker never does.
      waiting = waiting.filter(request => {
        if (!this.#isStopping(request.workerId)) return true
        request.resolve([])
        return false
      })

      if (waiting.length === 0) return

      // Read each time: the queue's policy is cached by the first fetch.
      const mode = this.#mode()
      const serving = mode === 'one' || collided ? waiting.slice(0, 1) : waiting
      let collision = false
      let jobs: types.Job<T>[]

      try {
        jobs = await this.#fetch(serving.length * this.#batchSize, () => { collision = true }, handedOut)
      } catch (err) {
        // Every worker still waiting reports the error as its own fetch's, so each gets a copy.
        waiting.forEach((request, i) => request.reject(i === 0 ? err : copyError(err)))
        return
      }

      const served = new Set<Request<T>>()

      for (let i = 0; i < serving.length && i * this.#batchSize < jobs.length; i++) {
        serving[i].resolve(jobs.slice(i * this.#batchSize, (i + 1) * this.#batchSize))
        served.add(serving[i])
      }

      handedOut.push(...jobs)

      waiting = waiting.filter(request => !served.has(request))

      if (waiting.length === 0) return

      if (collision) {
        // One key taken by another process voids a statement however many workers it claimed for.
        // The rest of the round claims one worker at a time, as separate workers would, so a
        // collision costs only the worker whose statement hit it.
        if (serving.length === 1 && !served.has(serving[0])) {
          serving[0].resolve([])
          waiting = waiting.filter(request => request !== serving[0])
        }

        collided = true
        continue
      }

      const more = jobs.length > 0 && (mode !== 'together' || collided)

      if (!more) {
        for (const request of waiting) request.resolve([])
        return
      }
    }
  }
}

// A copy of an error, with its class and fields, for a second worker to report. Worker appends
// its own id to the message.
function copyError (err: unknown): unknown {
  if (!(err instanceof Error)) return err

  const copy = Object.assign(Object.create(Object.getPrototypeOf(err)), err)

  Object.defineProperty(copy, 'message', { value: err.message, writable: true, configurable: true })
  Object.defineProperty(copy, 'stack', { value: err.stack, writable: true, configurable: true })

  if ('cause' in err) {
    Object.defineProperty(copy, 'cause', { value: err.cause, writable: true, configurable: true })
  }

  return copy
}

export { copyError }
export default Dispatcher
