/**
 * An error that is known to be temporary: the same call may succeed later.
 * `outage`: a dependency is down or refusing work as a whole, so it's retried
 * for as long as that lasts (see isOutageError()).
 */
export class TransientError extends Error {
  readonly outage: boolean

  constructor(
    message: string,
    options: { cause?: unknown; outage?: boolean } = {}
  ) {
    super(message, 'cause' in options ? { cause: options.cause } : undefined)
    this.name = 'TransientError'
    this.outage = options.outage ?? false
  }
}

/** Rejects a sleep or a retry loop whose signal aborted. */
export class ShutdownError extends Error {
  constructor() {
    super('shutting down')
    this.name = 'ShutdownError'
  }
}

// Socket and DNS errors of node:net and undici (fetch): the other side can't be
// reached, or the connection to it was lost.
const NETWORK_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_CLOSED'
])

// Network failures that carry no code.
const NETWORK_MESSAGES = /^(fetch failed|socket hang up)$/

// Error replies of a Redis that is loading, failing over or busy.
const REDIS_REPLIES =
  /^(LOADING|READONLY|MASTERDOWN|CLUSTERDOWN|TRYAGAIN|BUSY) /

type ErrorLike = {
  code?: unknown
  name?: unknown
  message?: unknown
  cause?: unknown
}

/** Whether `matches` accepts `error` or an error in its cause chain. */
function someCause(
  error: unknown,
  matches: (error: ErrorLike) => boolean
): boolean {
  let current = error
  for (let depth = 0; depth <= 5; depth++) {
    if (!current || typeof current !== 'object') return false
    if (matches(current)) return true
    current = (current as ErrorLike).cause
  }
  return false
}

const hasNetworkCode = (e: ErrorLike) =>
  typeof e.code === 'string' && NETWORK_CODES.has(e.code)

/**
 * The default `isTransient`: a TransientError, a socket or DNS error, a timeout
 * (a `TimeoutError`, as AbortSignal.timeout() throws) or a Redis that is
 * loading or failing over, anywhere in the cause chain. It knows nothing about
 * databases or HTTP statuses: throw a TransientError for those, or pass a
 * classifier of your own that falls back to this one.
 */
export function isTransientError(error: unknown): boolean {
  return someCause(
    error,
    (e) =>
      e instanceof TransientError ||
      hasNetworkCode(e) ||
      e.name === 'TimeoutError' ||
      e.name === 'MaxRetriesPerRequestError' ||
      (typeof e.message === 'string' &&
        (NETWORK_MESSAGES.test(e.message) ||
          (e.name === 'ReplyError' && REDIS_REPLIES.test(e.message))))
  )
}

/**
 * The default `isOutage`: a dependency is unreachable (a socket or DNS error)
 * or a TransientError says so with `outage`, anywhere in the cause chain.
 */
export function isOutageError(error: unknown): boolean {
  return someCause(
    error,
    (e) => (e instanceof TransientError && e.outage) || hasNetworkCode(e)
  )
}

export const BACKOFF_BASE_MS = 1_000
export const BACKOFF_MAX_MS = 30_000

/**
 * Delay before retry number `attempt` (1-based): exponential from 1 s, capped
 * at `maxMs`, with "equal jitter" (between half and all of it) so consumers
 * that failed together don't retry together.
 */
export function backoffDelay(
  attempt: number,
  random: () => number = Math.random,
  maxMs = BACKOFF_MAX_MS
) {
  const exponential = Math.min(
    maxMs,
    BACKOFF_BASE_MS * 2 ** Math.max(0, attempt - 1)
  )
  return Math.round(exponential / 2 + (random() * exponential) / 2)
}

/** Resolves after `ms`, or rejects with ShutdownError once `signal` aborts. */
export function sleep(ms: number, signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(new ShutdownError())
      return
    }
    const onAbort = () => {
      clearTimeout(timer)
      reject(new ShutdownError())
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

export type RetryInfo = {
  /** The try that failed (1-based). */
  attempt: number
  /** How long until the next one. */
  delayMs: number
}

export type RetryOptions = {
  /** Errors worth retrying. Default: isTransientError(). */
  isTransient?: (error: unknown) => boolean
  /**
   * Of the transient errors, those retried for as long as they last, whatever
   * `giveUpAfterMs` says. Default: isOutageError().
   */
  isOutage?: (error: unknown) => boolean
  /** Called before the wait for each retry. */
  onRetry?: (error: unknown, info: RetryInfo) => void
  /** Stops retrying, rejecting with ShutdownError, once aborted. */
  signal?: AbortSignal
  /** Rethrows a transient error that lasted this long. Default: never. */
  giveUpAfterMs?: number
  /** Longest wait between two tries. Default: 30 s. */
  backoffMaxMs?: number
  random?: () => number
}

/**
 * Runs `fn` until it succeeds, retrying transient errors with backoff. A
 * permanent error is rethrown at once.
 */
export async function retryTransient<T>(
  fn: (attempt: number) => T | Promise<T>,
  {
    isTransient = isTransientError,
    isOutage = isOutageError,
    onRetry,
    signal,
    giveUpAfterMs = Infinity,
    backoffMaxMs = BACKOFF_MAX_MS,
    random
  }: RetryOptions = {}
): Promise<T> {
  const giveUpAt = Date.now() + giveUpAfterMs
  for (let attempt = 1; ; attempt++) {
    if (signal?.aborted) throw new ShutdownError()
    try {
      return await fn(attempt)
    } catch (error) {
      if (!isTransient(error)) throw error
      if (Date.now() >= giveUpAt && !isOutage(error)) throw error
      const delayMs = backoffDelay(attempt, random, backoffMaxMs)
      onRetry?.(error, { attempt, delayMs })
      await sleep(delayMs, signal)
    }
  }
}
