import { setMaxListeners } from 'node:events'
import type { Redis } from 'ioredis'
import { Stream } from './stream.js'
import { StartFrom } from './lib/constants.js'
import { consumerName } from './lib/consumerName.js'
import type { Logger } from './lib/Logger.js'
import type { QueueItem } from './lib/QueueItem.js'
import {
  closeRedis,
  resilientRedisOptions,
  type ResilientRedisOptions
} from './lib/resilientRedis.js'
import {
  BACKOFF_MAX_MS,
  backoffDelay,
  isOutageError,
  isTransientError,
  retryTransient,
  ShutdownError,
  sleep,
  type RetryInfo
} from './lib/retry.js'

/**
 * A handler's result: nothing (or an empty array) if every message succeeded,
 * else one entry per message, an error for each that failed.
 */
export type BatchResult = void | readonly (Error | null | undefined)[]

export type BatchInfo = {
  /** Messages that succeeded. */
  ok: number
  /** Messages that failed: redelivered after the lease, or dead-lettered. */
  failed: number
  /** Messages left pending, unprocessed, because the consumer is stopping. */
  stopped: number
  ms: number
}

export type BatchConsumerOptions<T extends Record<string, unknown>> = {
  /** The stream's name, without the `stream:` prefix of its key. */
  stream: string
  consumerGroup: string
  /** Names this consumer in log lines and in its default consumer name. */
  service: string
  /**
   * Creates a Redis client; called for every connection the consumer needs, all
   * of which it closes itself. Pass `options` on to ioredis, e.g.
   * `(options) => new Redis(url, options)`: they make the connection survive a
   * Redis that restarts or vanishes (see resilientRedisOptions()).
   */
  createRedis: (options: ResilientRedisOptions) => Redis
  /**
   * Handles a batch of payloads. Throw if the whole batch failed, or return an
   * array with an error at the index of each message that failed. It must be
   * idempotent: a message can be delivered more than once.
   */
  handler: (payloads: T[]) => BatchResult | Promise<BatchResult>
  /** Most messages per handler call. Default: 500. */
  batchSize?: number
  /**
   * Batches handled at the same time, each by a consumer of its own in the
   * group. Default: 1.
   */
  parallel?: number
  /**
   * How long a failed message, or one held by a consumer that died, waits
   * before it's delivered again. Leases are extended while a batch is being
   * handled, so it needn't cover the handler. Default: 30 s.
   */
  leaseMs?: number
  /**
   * Deliveries before a message goes to the dead letter queue. Transient
   * failures retried in place don't use one up; a delivery cut short by a crash
   * or a stop does. Default: 3.
   */
  maxAttempts?: number
  /** Where a new consumer group starts. Default: the oldest message. */
  startFrom?: StartFrom
  /**
   * Stops the consumer, as stop() does. The consumer installs no signal
   * handlers itself: see installSignalHandlers().
   */
  signal?: AbortSignal
  /**
   * The consumer's name in the group. Default: see consumerName(). With
   * `parallel` above 1 each consumer's name gets a suffix, `-<n>`.
   */
  consumerId?: string
  /**
   * Take over, on start, the messages an earlier process with the same consumer
   * name left pending, instead of waiting for their lease. Turn it off if
   * several live processes could share a name. Default: true.
   */
  reclaimOwn?: boolean
  /** Remove the group's idle consumers with nothing pending. Default: true. */
  removeIdle?: boolean
  /** How long is idle, and the time between two checks. Default: 1 hour. */
  idleConsumerMs?: number
  /** Failures worth retrying in place. Default: isTransientError(). */
  isTransient?: (error: unknown) => boolean
  /**
   * Of the transient failures, those retried for as long as they last rather
   * than for `transientMaxMs`. Default: isOutageError().
   */
  isOutage?: (error: unknown) => boolean
  /**
   * How long a batch's transient failures are retried in place before it fails.
   * Default: 15 minutes.
   */
  transientMaxMs?: number
  /** Longest wait between two retries in place. Default: 30 s. */
  backoffMaxMs?: number
  /**
   * After a batch failed, how many of its messages are retried at the same time
   * (each in a call of its own). Default: 4.
   */
  isolationConcurrency?: number
  /**
   * On stop, how long to wait for the batches in progress. Default: 20 s, which
   * with the 5 s for the last acknowledgements fits in Kubernetes' default
   * grace period of 30 s.
   */
  shutdownTimeoutMs?: number
  /** Called after each batch. */
  onBatch?: (info: BatchInfo) => void
  /** Called before each retry in place of a transient failure. */
  onTransient?: (error: unknown, info: RetryInfo) => void
  /** Default: `console` for warnings and errors, nothing below them. */
  logger?: Logger
}

type Outcome =
  | { status: 'ok' }
  | { status: 'stopped'; error: unknown }
  | { status: 'failed'; error: unknown; logged?: boolean }

const OK: Outcome = { status: 'ok' }

/**
 * Longest blocking read. It bounds how long a dead connection goes unnoticed
 * (this plus the socket timeout's margin), whatever the lease.
 */
const BLOCK_MS = 5_000

/** On stop, how long to wait for the last acknowledgements. */
const ACK_TIMEOUT_MS = 5_000

/** Connection errors are logged at most this often. */
const CONNECTION_LOG_INTERVAL_MS = 30_000

/** The first check for idle consumers waits for the group to be created. */
const FIRST_IDLE_CHECK_MS = 30_000

/**
 * Removes the consumers of a group that are idle with nothing pending. A script
 * because removing a consumer drops its pending messages: between a separate
 * check and removal it could have read some.
 */
const REMOVE_IDLE_LUA = `
local key, group, idle = KEYS[1], ARGV[1], tonumber(ARGV[2])
local own, removed = {}, {}
for i = 3, #ARGV do own[ARGV[i]] = true end
for _, fields in ipairs(redis.call('XINFO', 'CONSUMERS', key, group)) do
  local c = {}
  for i = 1, #fields, 2 do c[fields[i]] = fields[i + 1] end
  if not own[c.name] and c.pending == 0 and c.idle > idle then
    redis.call('XGROUP', 'DELCONSUMER', key, group, c.name)
    removed[#removed + 1] = c.name
  end
end
return removed
`

const defaultLogger: Logger = {
  debug: () => {},
  info: () => {},
  warn: (...args) => console.warn(...args),
  error: (...args) => console.error(...args)
}

function isPayload(value: unknown) {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

const seconds = (ms: number) => `${(ms / 1000).toFixed(1)}s`

/**
 * Consumes a stream in batches; the TypeScript counterpart of the Python
 * library's BatchConsumer, built on Stream.process().
 *
 * - `handler` gets a batch of payloads, and says which of them failed.
 * - Transient failures (a dependency down or overloaded) are retried in place
 *   with backoff: the batch stays leased, nothing more is read and no delivery
 *   is used up. After `transientMaxMs` the batch fails as a whole, so an error
 *   wrongly classed as transient can't stall the consumer for good. An outage
 *   is waited out for as long as it lasts.
 * - Permanent failures: the messages of a batch that failed are retried one at
 *   a time, so a poison message only fails itself. A failed message is
 *   delivered again after the lease and, after `maxAttempts` failed deliveries,
 *   goes to the dead letter queue.
 * - A stable consumer name, so a restart takes over its own pending messages;
 *   idle consumers with nothing pending are removed from the group.
 * - On stop it reads no more, lets the batches in progress finish and
 *   acknowledges them. A batch waiting to be retried stays pending instead.
 */
export class BatchConsumer<T extends Record<string, unknown>> {
  /** The names of this process' consumers in the group. */
  readonly consumerIds: readonly string[]

  private readonly options
  private readonly logger: Logger
  private readonly stopping = new AbortController()
  private readonly clients = new Set<Redis>()
  private readonly blockMs: number
  private batchesInProgress = 0
  private connectionErrorLoggedAt = -Infinity
  private started = false

  constructor(options: BatchConsumerOptions<T>) {
    this.options = {
      ...options,
      batchSize: options.batchSize ?? 500,
      parallel: options.parallel ?? 1,
      leaseMs: options.leaseMs ?? 30_000,
      maxAttempts: options.maxAttempts ?? 3,
      startFrom: options.startFrom ?? StartFrom.Oldest,
      reclaimOwn: options.reclaimOwn ?? true,
      removeIdle: options.removeIdle ?? true,
      idleConsumerMs: options.idleConsumerMs ?? 60 * 60_000,
      isTransient: options.isTransient ?? isTransientError,
      isOutage: options.isOutage ?? isOutageError,
      transientMaxMs: options.transientMaxMs ?? 15 * 60_000,
      backoffMaxMs: options.backoffMaxMs ?? BACKOFF_MAX_MS,
      isolationConcurrency: options.isolationConcurrency ?? 4,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? 20_000
    }
    const { batchSize, parallel, maxAttempts, isolationConcurrency } =
      this.options
    for (const [name, value] of Object.entries({
      batchSize,
      parallel,
      maxAttempts,
      isolationConcurrency
    })) {
      if (!Number.isInteger(value) || value < 1) {
        throw new Error(`${name} must be a positive integer, not ${value}`)
      }
    }
    this.logger = options.logger ?? defaultLogger
    this.blockMs = Math.min(BLOCK_MS, this.options.leaseMs)
    this.consumerIds = Array.from({ length: parallel }, (_, index) =>
      consumerName(options.service, {
        explicit: options.consumerId,
        index: parallel === 1 ? undefined : index
      })
    )
    // Every loop listens to it, and there may be many.
    setMaxListeners(0, this.stopping.signal)
  }

  /** Stops the consumer; run() resolves once it has. */
  stop() {
    this.stopping.abort()
  }

  /**
   * Consumes until stopped, then closes its Redis connections and resolves. It
   * doesn't reject: a loop that fails is started again. Call it once.
   */
  async run(): Promise<void> {
    if (this.started) throw new Error('A BatchConsumer can only run once')
    this.started = true
    const { signal, service, stream, consumerGroup } = this.options
    const { batchSize, leaseMs, maxAttempts, removeIdle } = this.options
    const stop = () => this.stop()
    if (signal?.aborted) stop()
    signal?.addEventListener('abort', stop, { once: true })
    this.logger.info(
      `${service}: consuming stream:${stream} as ${consumerGroup}/${this.consumerIds.join(',')} (batches of up to ${batchSize}, lease ${leaseMs} ms, ${maxAttempts} attempts)`
    )

    const loops = Promise.all(this.consumerIds.map((id) => this.runLoop(id)))
    if (removeIdle) void this.removeIdleConsumers()
    const finished = new AbortController()
    try {
      await Promise.race([loops, this.shutdownTimeout(finished.signal)])
    } finally {
      finished.abort()
      signal?.removeEventListener('abort', stop)
      for (const redis of this.clients) this.close(redis)
    }
    this.logger.info(`${service}: stopped`)
  }

  // ---------------------------------------------------------------- the loop

  /** Runs Stream.process() until stopped, starting it again if it ends. */
  private async runLoop(consumerId: string) {
    const { service, consumerGroup, leaseMs, maxAttempts } = this.options
    const { signal } = this.stopping
    let failures = 0
    let reclaimOwn = this.options.reclaimOwn
    while (!signal.aborted) {
      const startedAt = Date.now()
      const clients: Redis[] = []
      let failure: unknown = new Error('process() returned without being told')
      try {
        const stream = new Stream<T>({
          name: this.options.stream,
          createRedis: () => {
            const redis = this.createRedis()
            clients.push(redis)
            return redis
          },
          logger: this.logger
        })
        await stream.process<Outcome>(
          {
            signal,
            consumerGroup,
            consumerId,
            startFrom: this.options.startFrom,
            batchSize: this.options.batchSize,
            leaseMs,
            blockMs: this.blockMs,
            // Only on the first start: after that, what's pending under this
            // name is what this process failed, which waits for its lease.
            reclaimOwn,
            // Callbacks only report the outcome of the batch, so all at once.
            concurrency: this.options.batchSize,
            shouldRetry: (attempts) => attempts < maxAttempts,
            map: (payloads) => this.runBatch(payloads),
            onError: (error, item) => this.logFailure(error, item)
          },
          async ({ data: outcome }) => {
            // Not acknowledged: delivered again after the lease.
            if (outcome.status !== 'ok') throw outcome.error
          }
        )
      } catch (error) {
        failure = error
      } finally {
        for (const redis of clients) this.close(redis)
      }
      if (signal.aborted) return
      reclaimOwn = false
      failures = Date.now() - startedAt > BACKOFF_MAX_MS ? 1 : failures + 1
      const delayMs = backoffDelay(failures)
      this.logger.error(
        `${service}: consumer ${consumerId} failed, restarting in ${seconds(delayMs)}`,
        failure
      )
      await sleep(delayMs, signal).catch(() => {})
    }
  }

  private logFailure(
    error: unknown,
    { id, attempts, data }: QueueItem<Outcome>
  ) {
    if (data.status !== 'failed' || data.logged) return
    const { service, leaseMs, maxAttempts } = this.options
    const next =
      attempts + 1 >= maxAttempts
        ? 'next goes to the dead letter queue'
        : `retried in ${seconds(leaseMs)}`
    this.logger.error(
      `${service}: message ${id} failed (delivery ${attempts + 1}/${maxAttempts}, ${next})`,
      error
    )
  }

  // --------------------------------------------------------------- the batch

  /** Stream.process()' `map` step: an outcome per message. Never throws. */
  private async runBatch(data: readonly unknown[]): Promise<Outcome[]> {
    this.batchesInProgress++
    const start = performance.now()
    let outcomes: Outcome[]
    try {
      const valid = data.filter(isPayload) as T[]
      const results = (valid.length ? await this.handle(valid) : []).values()
      outcomes = data.map((x) =>
        isPayload(x)
          ? results.next().value!
          : {
              status: 'failed',
              error: new Error(`Not a JSON object: ${JSON.stringify(x)}`)
            }
      )
    } catch (error) {
      // Not from the handler: e.g. an `isTransient` that threw.
      outcomes = data.map(() => ({ status: 'failed', error }))
    } finally {
      this.batchesInProgress--
    }
    const count = (status: Outcome['status']) =>
      outcomes.filter((x) => x.status === status).length
    this.callHook('onBatch', () =>
      this.options.onBatch?.({
        ok: count('ok'),
        failed: count('failed'),
        stopped: count('stopped'),
        ms: performance.now() - start
      })
    )
    return outcomes
  }

  /** Handles a batch and, if it fails permanently, each message by itself. */
  private async handle(payloads: T[]): Promise<Outcome[]> {
    const { service, isTransient, isolationConcurrency } = this.options
    // One window for the batch's transient failures, retries by message
    // included.
    const giveUpAt = Date.now() + this.options.transientMaxMs
    const failed = await this.attempt(payloads, giveUpAt)
    if (Array.isArray(failed)) return failed
    if (failed.status === 'stopped') return payloads.map(() => failed)
    if (isTransient(failed.error)) {
      // A dependency is failing, not a message: retrying them one at a time
      // would only repeat it.
      this.logger.error(
        `${service}: gave up on a batch of ${payloads.length} after ${seconds(this.options.transientMaxMs)} of transient failures; it's delivered again after the lease`,
        failed.error
      )
      return payloads.map(() => ({ ...failed, logged: true }))
    }
    if (payloads.length === 1) return [failed]

    this.logger.warn(
      `${service}: batch of ${payloads.length} failed, retrying its messages one at a time`,
      failed.error
    )
    const outcomes: Outcome[] = []
    const entries = payloads.entries()
    const worker = async () => {
      for (const [index, payload] of entries) {
        const outcome = await this.attempt([payload], giveUpAt)
        outcomes[index] = Array.isArray(outcome) ? outcome[0]! : outcome
      }
    }
    await Promise.all(Array.from({ length: isolationConcurrency }, worker))
    return outcomes
  }

  /**
   * Calls the handler, retrying transient failures in place. An outcome per
   * message, or a single one if the call itself failed.
   */
  private async attempt(
    payloads: T[],
    giveUpAt: number
  ): Promise<Outcome[] | Exclude<Outcome, { status: 'ok' }>> {
    const { service, handler, isTransient, isOutage } = this.options
    const what = `${service}: batch of ${payloads.length}`
    const startedAt = Date.now()
    let retries = 0
    try {
      const result = await retryTransient(() => handler(payloads), {
        isTransient,
        isOutage,
        signal: this.stopping.signal,
        giveUpAfterMs: giveUpAt - startedAt,
        backoffMaxMs: this.options.backoffMaxMs,
        onRetry: (error, info) => {
          retries++
          this.callHook('onTransient', () =>
            this.options.onTransient?.(error, info)
          )
          // One warning per outage, not one per retry.
          this.logger[retries === 1 ? 'warn' : 'debug'](
            `${what} failed (try ${info.attempt}), retrying in ${seconds(info.delayMs)}`,
            error
          )
        }
      })
      if (retries) {
        this.logger.info(
          `${what} went through after ${seconds(Date.now() - startedAt)} of transient failures (${retries} retries)`
        )
      }
      const errors = result ?? []
      if (errors.length && errors.length !== payloads.length) {
        throw new Error(
          `The handler returned ${errors.length} results for ${payloads.length} messages`
        )
      }
      return payloads.map((_, i) =>
        errors[i] == null ? OK : { status: 'failed', error: errors[i] }
      )
    } catch (error) {
      return {
        status: error instanceof ShutdownError ? 'stopped' : 'failed',
        error
      }
    }
  }

  /** A hook that throws must not fail messages that were processed. */
  private callHook(name: string, hook: () => void) {
    try {
      hook()
    } catch (error) {
      this.logger.error(`${this.options.service}: ${name} threw`, error)
    }
  }

  // ------------------------------------------------ connections and shutdown

  private createRedis() {
    const redis = this.options.createRedis(resilientRedisOptions(this.blockMs))
    this.clients.add(redis)
    redis.on('error', (error: unknown) => {
      const now = Date.now()
      if (now - this.connectionErrorLoggedAt < CONNECTION_LOG_INTERVAL_MS) {
        return
      }
      this.connectionErrorLoggedAt = now
      this.logger.warn(`${this.options.service}: Redis connection error`, error)
    })
    return redis
  }

  private close(redis: Redis) {
    this.clients.delete(redis)
    closeRedis(redis)
  }

  /**
   * Resolves once the consumer was told to stop and has had its time: for the
   * batches in progress, then for their acknowledgements (which wait for as
   * long as Redis is down).
   */
  private async shutdownTimeout(finished: AbortSignal) {
    const { service, shutdownTimeoutMs } = this.options
    const { signal } = this.stopping
    if (!signal.aborted) {
      await new Promise<void>((resolve) =>
        signal.addEventListener('abort', () => resolve(), { once: true })
      )
    }
    if (this.batchesInProgress) {
      this.logger.info(
        `${service}: stopping once ${this.batchesInProgress} batch(es) in progress are done`
      )
    }
    try {
      const deadline = Date.now() + shutdownTimeoutMs
      while (this.batchesInProgress && Date.now() < deadline) {
        await sleep(50, finished)
      }
      if (this.batchesInProgress) {
        this.logger.warn(
          `${service}: ${this.batchesInProgress} batch(es) still in progress after ${seconds(shutdownTimeoutMs)}; their messages stay pending`
        )
        return
      }
      await sleep(ACK_TIMEOUT_MS, finished)
      this.logger.warn(
        `${service}: stopped without an answer from Redis; messages not acknowledged are delivered again`
      )
    } catch {
      // The loops finished in time.
    }
  }

  // ------------------------------------------------------------ housekeeping

  private async removeIdleConsumers() {
    const { service, stream, consumerGroup, idleConsumerMs } = this.options
    const { signal } = this.stopping
    let redis: Redis | undefined
    let wait = Math.min(FIRST_IDLE_CHECK_MS, idleConsumerMs)
    while (!signal.aborted) {
      try {
        await sleep(wait, signal)
        wait = idleConsumerMs
        redis ??= this.createRedis()
        const removed = (await redis.eval(
          REMOVE_IDLE_LUA,
          1,
          `stream:${stream}`,
          consumerGroup,
          idleConsumerMs,
          ...this.consumerIds
        )) as string[]
        if (removed.length) {
          this.logger.info(
            `${service}: removed ${removed.length} idle consumer(s) of ${consumerGroup}: ${removed.join(', ')}`
          )
        }
      } catch (error) {
        if (signal.aborted) return
        // The stream or group doesn't exist (yet): try again later.
        if (/NOGROUP|no such key/i.test(String(error))) continue
        this.logger.warn(`${service}: removing idle consumers failed`, error)
      }
    }
  }
}
