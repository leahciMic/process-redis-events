import { afterEach, describe, expect, it, vi } from 'vitest'
import os from 'node:os'
import {
  backoffDelay,
  CONSUMER_NAME_ENV,
  consumerName,
  installSignalHandlers,
  isOutageError,
  isTransientError,
  resilientRedisOptions,
  retryTransient,
  ShutdownError,
  sleep,
  TransientError
} from '../index.js'

const withFields = (fields: object, message = 'x') =>
  Object.assign(new Error(message), fields)

describe('classification of errors', () => {
  it.each<[string, unknown]>([
    ['socket error', withFields({ code: 'ECONNREFUSED' })],
    ['DNS error', withFields({ code: 'EAI_AGAIN' })],
    ['TransientError marked as one', new TransientError('x', { outage: true })],
    [
      'cause',
      new TypeError('fetch failed', {
        cause: withFields({ code: 'UND_ERR_SOCKET' })
      })
    ]
  ])('an outage: %s', (_, error) => {
    expect(isTransientError(error)).toBe(true)
    expect(isOutageError(error)).toBe(true)
  })

  it.each<[string, unknown]>([
    ['TransientError', new TransientError('overloaded')],
    ['timeout', new DOMException('x', 'TimeoutError')],
    ['fetch without a cause', new TypeError('fetch failed')],
    [
      'Redis loading',
      withFields({ name: 'ReplyError' }, 'LOADING Redis is loading')
    ]
  ])('transient, but not an outage: %s', (_, error) => {
    expect(isTransientError(error)).toBe(true)
    expect(isOutageError(error)).toBe(false)
  })

  it.each<[string, unknown]>([
    ['plain error', new Error('bug')],
    ['another code', withFields({ code: 'ENOENT' })],
    ['Redis reply', withFields({ name: 'ReplyError' }, 'WRONGTYPE x')],
    ['shutdown', new ShutdownError()],
    ['not an error', 'fetch failed'],
    ['nothing', undefined]
  ])('permanent: %s', (_, error) => {
    expect(isTransientError(error)).toBe(false)
    expect(isOutageError(error)).toBe(false)
  })

  it('survives a cause that refers to itself', () => {
    const error = new Error('x')
    error.cause = error
    expect(isTransientError(error)).toBe(false)
  })
})

describe('backoffDelay', () => {
  it('grows exponentially, with jitter, up to the cap', () => {
    const delay = (attempt: number, random: number, maxMs?: number) =>
      backoffDelay(attempt, () => random, maxMs)
    expect(delay(1, 0)).toBe(500)
    expect(delay(1, 1)).toBe(1_000)
    expect(delay(3, 1)).toBe(4_000)
    expect(delay(50, 1)).toBe(30_000)
    expect(delay(50, 1, 100)).toBe(100)
  })
})

describe('retryTransient', () => {
  const failing = (times: number, error: unknown) => {
    let calls = 0
    return vi.fn(() => {
      if (++calls <= times) throw error
      return 'ok'
    })
  }

  it('retries transient errors until it succeeds', async () => {
    const error = new TransientError('down')
    const fn = failing(2, error)
    const onRetry = vi.fn()
    expect(await retryTransient(fn, { backoffMaxMs: 5, onRetry })).toBe('ok')
    expect(fn.mock.calls).toEqual([[1], [2], [3]])
    expect(onRetry).toHaveBeenCalledTimes(2)
    expect(onRetry).toHaveBeenLastCalledWith(error, {
      attempt: 2,
      delayMs: expect.any(Number)
    })
  })

  it('rethrows a permanent error at once', async () => {
    const fn = failing(1, new Error('bug'))
    await expect(retryTransient(fn)).rejects.toThrow('bug')
    expect(fn).toHaveBeenCalledTimes(1)
  })

  it('gives up on a transient error, but not on an outage', async () => {
    const options = { giveUpAfterMs: 0, backoffMaxMs: 5 }
    const transient = failing(3, new TransientError('overloaded'))
    await expect(retryTransient(transient, options)).rejects.toThrow(
      'overloaded'
    )
    expect(transient).toHaveBeenCalledTimes(1)
    const outage = failing(3, new TransientError('down', { outage: true }))
    expect(await retryTransient(outage, options)).toBe('ok')
  })

  it('stops waiting once aborted', async () => {
    const controller = new AbortController()
    const promise = retryTransient(failing(9, new TransientError('down')), {
      signal: controller.signal
    })
    setTimeout(() => controller.abort(), 20)
    await expect(promise).rejects.toThrow(ShutdownError)
    await expect(sleep(1, controller.signal)).rejects.toThrow(ShutdownError)
  })
})

describe('consumerName', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
  })

  it('is explicit, else from the environment, else the hostname', () => {
    vi.stubEnv(CONSUMER_NAME_ENV, '')
    vi.stubEnv('HOSTNAME', '')
    expect(consumerName('mailer')).toBe(`${os.hostname()}-mailer`)
    vi.stubEnv('HOSTNAME', 'pod-1')
    expect(consumerName('mailer')).toBe('pod-1-mailer')
    expect(consumerName('mailer', { index: 2 })).toBe('pod-1-mailer-2')
    vi.stubEnv(CONSUMER_NAME_ENV, 'fixed')
    expect(consumerName('mailer', { index: 0 })).toBe('fixed-0')
    expect(consumerName('mailer', { explicit: 'mine' })).toBe('mine')
  })
})

describe('installSignalHandlers', () => {
  it('aborts the controller, until removed', () => {
    const before = process.listenerCount('SIGUSR2')
    const controller = new AbortController()
    const remove = installSignalHandlers(controller, ['SIGUSR2'])
    expect(process.listenerCount('SIGUSR2')).toBe(before + 1)
    process.emit('SIGUSR2')
    expect(controller.signal.aborted).toBe(true)
    remove()
    expect(process.listenerCount('SIGUSR2')).toBe(before)
  })
})

it('resilientRedisOptions leaves room for the longest blocking command', () => {
  expect(resilientRedisOptions(5_000)).toEqual({
    maxRetriesPerRequest: null,
    socketTimeout: 20_000
  })
})
