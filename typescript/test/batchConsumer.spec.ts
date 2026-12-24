import { afterEach, describe, expect, it, vi } from 'vitest'
import net from 'node:net'
import { Redis } from 'ioredis'
import { nanoid } from 'nanoid'
import pDefer from 'p-defer'
import {
  BatchConsumer,
  Stream,
  TransientError,
  StartFrom,
  type BatchConsumerOptions,
  type BatchInfo
} from '../index.js'

// Tests run against REDIS_URL (default redis://localhost:6379). Use a
// throwaway Redis: the tests create and delete streams.
const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:6379'

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

type Data = { id: string }
type Options = Partial<BatchConsumerOptions<Data>>

const cleanups: Array<() => Promise<unknown>> = []

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) {
    await fn().catch(() => {})
  }
  vi.restoreAllMocks()
})

function setup() {
  const name = nanoid()
  const key = `stream:${name}`
  const dlqKey = `stream:dlq:${name}`
  const admin = new Redis(REDIS_URL)
  cleanups.push(async () => {
    await admin.del(key, dlqKey)
    await admin.quit()
  })

  const add = async (...ids: string[]) => {
    for (const id of ids) {
      await admin.xadd(key, '*', 'data', JSON.stringify({ id }))
    }
  }

  /** Starts a consumer; its log lines, clients and finished batches are kept. */
  const start = (options: Options = {}) => {
    const lines: string[] = []
    const log = (level: string) => (message: string) =>
      void lines.push(`${level}: ${message}`)
    const clients: Redis[] = []
    const batches: BatchInfo[] = []
    const handled: string[] = []
    const consumer = new BatchConsumer<Data>({
      stream: name,
      consumerGroup: 'g',
      service: 'test',
      createRedis: (redisOptions) => {
        const redis = new Redis(REDIS_URL, redisOptions)
        clients.push(redis)
        return redis
      },
      handler: (payloads) => void handled.push(...payloads.map((x) => x.id)),
      leaseMs: 500,
      backoffMaxMs: 20,
      onBatch: (info) => void batches.push(info),
      logger: {
        debug: log('debug'),
        info: log('info'),
        warn: log('warn'),
        error: log('error')
      },
      ...options
    })
    const done = consumer.run()
    const stop = async () => {
      consumer.stop()
      await done
    }
    cleanups.push(stop)
    return { consumer, done, stop, lines, clients, batches, handled }
  }

  const pending = async () =>
    ((await admin.xpending(key, 'g')) as [number, ...unknown[]])[0]
  /** Deliveries per message id still pending */
  const deliveries = async () =>
    (
      (await admin.xpending(key, 'g', '-', '+', 100)) as [
        string,
        string,
        number,
        number
      ][]
    ).map((x) => x[3])
  const dead = async () =>
    (await admin.xrange(dlqKey, '-', '+')).map(
      ([, fields]) =>
        JSON.parse(fields[1]!) as Data & {
          _dlqMetadata: { attempts: number; consumerId: string }
        }
    )
  const consumers = async () =>
    ((await admin.xinfo('CONSUMERS', key, 'g')) as unknown[][]).map(
      (fields) => fields[1]
    )
  const allAcked = () =>
    vi.waitFor(async () => {
      const [group] = (await admin.xinfo('GROUPS', key)) as unknown[][]
      const info = await admin.xinfo('STREAM', key)
      const last = (info as unknown[])[
        (info as unknown[]).indexOf('last-generated-id') + 1
      ]
      expect(group![group!.indexOf('last-delivered-id') + 1]).toBe(last)
      expect(await pending()).toBe(0)
    }, 5_000)
  return {
    name,
    key,
    admin,
    add,
    start,
    pending,
    deliveries,
    dead,
    consumers,
    allAcked
  }
}

describe('batches', () => {
  it('handles messages in batches, the ones older than the group included', async () => {
    const { add, start, allAcked } = setup()
    const ids = Array.from({ length: 25 }, (_, i) => `m${i}`)
    await add(...ids)
    const { handled, batches, stop, clients } = start({ batchSize: 10 })
    await allAcked()
    expect(handled).toEqual(ids)
    expect(batches.map((x) => x.ok)).toEqual([10, 10, 5])
    await stop()
    // run() leaves no connection behind
    await vi.waitFor(() =>
      expect(clients.map((x) => x.status)).toEqual(clients.map(() => 'end'))
    )
  })

  it('handles batches in parallel, each as a consumer of its own', async () => {
    const { add, start, allAcked, consumers } = setup()
    await add('a', 'b')
    const both = pDefer<void>()
    let running = 0
    const { consumer } = start({
      batchSize: 1,
      parallel: 2,
      consumerId: 'c',
      handler: async () => {
        if (++running === 2) both.resolve()
        await both.promise
      }
    })
    await allAcked()
    expect(consumer.consumerIds).toEqual(['c-0', 'c-1'])
    expect((await consumers()).sort()).toEqual(['c-0', 'c-1'])
  })

  it('extends the lease while a batch is in progress', async () => {
    const { add, start, allAcked, dead } = setup()
    await add('slow')
    const handler = vi.fn(async () => {
      await sleep(1_500)
    })
    start({ handler, leaseMs: 300, parallel: 2 })
    await sleep(500)
    await allAcked()
    expect(handler).toHaveBeenCalledTimes(1)
    expect(await dead()).toEqual([])
  })

  it('rejects options that make no sense, and a second run()', async () => {
    const { start } = setup()
    expect(() => start({ batchSize: 0 })).toThrow(/batchSize/)
    const { consumer } = start()
    await expect(consumer.run()).rejects.toThrow(/only run once/)
  })
})

describe('permanent failures', () => {
  it('a poison message that makes the batch throw fails alone', async () => {
    const { add, start, dead, allAcked } = setup()
    await add('a', 'poison', 'b')
    const calls: string[][] = []
    const { lines, batches } = start({
      maxAttempts: 2,
      handler: (payloads) => {
        const ids = payloads.map((x) => x.id)
        calls.push(ids)
        if (ids.includes('poison')) throw new Error('cannot process')
      }
    })
    await vi.waitFor(async () => expect(await dead()).toHaveLength(1), 8_000)
    expect(calls[0]).toEqual(['a', 'poison', 'b'])
    expect(calls.slice(1, 4).flat().sort()).toEqual(['a', 'b', 'poison'])
    // Only the poison message was delivered again.
    expect(calls.slice(4)).toEqual([['poison']])
    expect(await dead()).toMatchObject([
      { id: 'poison', _dlqMetadata: { attempts: 2 } }
    ])
    await allAcked()
    expect(batches.map(({ ok, failed }) => [ok, failed])).toEqual([
      [2, 1],
      [0, 1]
    ])
    expect(lines.filter((x) => /^error: .*failed \(delivery/.test(x))).toEqual([
      expect.stringMatching(/delivery 1\/2, retried in 0\.5s/),
      expect.stringMatching(/delivery 2\/2, next goes to the dead letter/)
    ])
  })

  it('takes a result per message, without handling the batch again', async () => {
    const { add, start, dead, allAcked } = setup()
    await add('a', 'bad', 'b')
    const calls: string[][] = []
    start({
      maxAttempts: 1,
      handler: (payloads) => {
        calls.push(payloads.map((x) => x.id))
        return payloads.map((x) =>
          x.id === 'bad' ? new Error('bad') : x.id === 'a' ? null : undefined
        )
      }
    })
    await vi.waitFor(async () => expect(await dead()).toHaveLength(1), 8_000)
    expect(calls).toEqual([['a', 'bad', 'b']])
    expect((await dead())[0]!.id).toBe('bad')
    await allAcked()
  })

  it('fails messages whose results are missing', async () => {
    const { add, start, dead } = setup()
    await add('a', 'b')
    const { lines } = start({
      maxAttempts: 1,
      handler: () => [undefined, undefined, undefined]
    })
    await vi.waitFor(async () => expect(await dead()).toHaveLength(2), 8_000)
    expect(lines.join('\n')).toMatch(/batch of 2 failed, retrying its messages/)
  })

  it('fails a payload that is not an object, and handles the rest', async () => {
    const { add, admin, key, start, pending } = setup()
    await admin.xadd(key, '*', 'data', '[1]')
    await add('a')
    const { handled, batches } = start({ leaseMs: 60_000 })
    await vi.waitFor(() => expect(batches).toHaveLength(1))
    expect(batches[0]).toMatchObject({ ok: 1, failed: 1 })
    expect(handled).toEqual(['a'])
    await vi.waitFor(async () => expect(await pending()).toBe(1))
  })

  it('a hook that throws fails nothing', async () => {
    const { add, start, allAcked } = setup()
    await add('a')
    const { lines, handled } = start({
      onBatch: () => {
        throw new Error('hook')
      }
    })
    await vi.waitFor(() => expect(handled).toEqual(['a']))
    await allAcked()
    expect(lines).toContain('error: test: onBatch threw')
  })
})

describe('transient failures', () => {
  const failTimes = (times: number, error: unknown) => {
    let calls = 0
    return vi.fn(() => {
      if (++calls <= times) throw error
    })
  }

  it('are retried in place without using up a delivery', async () => {
    const { add, start, dead, allAcked } = setup()
    await add('a', 'b')
    const error = new TransientError('overloaded')
    const handler = failTimes(4, error)
    const onTransient = vi.fn()
    const { lines, batches } = start({ handler, onTransient, maxAttempts: 1 })
    await vi.waitFor(() => expect(batches).toHaveLength(1), 5_000)
    await allAcked()
    expect(batches[0]).toMatchObject({ ok: 2, failed: 0 })
    // Always the whole batch
    expect(handler.mock.calls).toEqual(
      Array.from({ length: 5 }, () => [[{ id: 'a' }, { id: 'b' }]])
    )
    expect(onTransient).toHaveBeenCalledTimes(4)
    expect(onTransient.mock.calls[0]![0]).toBe(error)
    expect(await dead()).toEqual([])
    // One warning, then the end of it
    expect(lines.filter((x) => x.startsWith('warn'))).toHaveLength(1)
    expect(lines.join('\n')).toMatch(/info: .*went through after .*4 retries/)
  })

  it('fail the batch as a whole after transientMaxMs', async () => {
    const { add, start, dead } = setup()
    await add('a', 'b')
    const sizes: number[] = []
    const handler = (payloads: Data[]) => {
      sizes.push(payloads.length)
      throw new TransientError('overloaded')
    }
    const { lines } = start({ handler, transientMaxMs: 0, maxAttempts: 2 })
    await vi.waitFor(async () => expect(await dead()).toHaveLength(2), 8_000)
    // Two deliveries, never one message at a time
    expect(sizes).toEqual([2, 2])
    expect(lines.filter((x) => x.startsWith('error'))).toEqual([
      expect.stringMatching(/gave up on a batch of 2/),
      expect.stringMatching(/gave up on a batch of 2/)
    ])
  })

  it('are waited out when a dependency is down, however long', async () => {
    const { add, start, dead, allAcked } = setup()
    await add('a')
    const refused = Object.assign(new Error('x'), { code: 'ECONNREFUSED' })
    const handler = failTimes(20, new Error('query failed', { cause: refused }))
    const { batches } = start({ handler, transientMaxMs: 0, maxAttempts: 1 })
    await vi.waitFor(() => expect(batches).toHaveLength(1), 5_000)
    await allAcked()
    expect(handler).toHaveBeenCalledTimes(21)
    expect(await dead()).toEqual([])
  })

  it('are what isTransient and isOutage say they are', async () => {
    const { add, start, dead, allAcked } = setup()
    await add('a')
    const { batches } = start({
      handler: failTimes(3, new Error('503')),
      isTransient: (error) => String(error).includes('503'),
      isOutage: (error) => String(error).includes('503'),
      transientMaxMs: 0,
      maxAttempts: 1
    })
    await vi.waitFor(() => expect(batches).toHaveLength(1), 5_000)
    await allAcked()
    expect(await dead()).toEqual([])
  })
})

describe('restarts', () => {
  /** Reads everything as `consumer` and never acknowledges it. */
  async function readAndDie(
    { admin, key }: ReturnType<typeof setup>,
    consumer: string
  ) {
    await admin.xgroup('CREATE', key, 'g', '0', 'MKSTREAM')
    await admin.xreadgroup('GROUP', 'g', consumer, 'STREAMS', key, '>')
  }

  it('takes over its own pending messages at once, a delivery each', async () => {
    const test = setup()
    await test.add('a', 'b', 'gone', 'c')
    await readAndDie(test, 'me')
    const [, , gone] = await test.admin.xrange(test.key, '-', '+')
    await test.admin.xdel(test.key, gone![0])
    await test.add('new')
    const { handled, batches } = test.start({
      consumerId: 'me',
      leaseMs: 60_000,
      batchSize: 2,
      handler: (payloads) => {
        handled.push(...payloads.map((x) => x.id))
        return payloads.map((x) => (x.id === 'b' ? new Error('b') : null))
      }
    })
    await vi.waitFor(() => expect(handled).toEqual(['a', 'b', 'c', 'new']))
    await vi.waitFor(async () => expect(await test.pending()).toBe(1))
    expect(await test.deliveries()).toEqual([2])
    expect(batches).toHaveLength(3)
  })

  it('dead-letters its own pending messages that ran out of deliveries', async () => {
    const test = setup()
    await test.add('crasher')
    await readAndDie(test, 'me')
    const { handled } = test.start({
      consumerId: 'me',
      leaseMs: 60_000,
      maxAttempts: 1
    })
    await vi.waitFor(async () =>
      expect(await test.dead()).toMatchObject([{ id: 'crasher' }])
    )
    expect(handled).toEqual([])
  })

  it('leaves them to their lease without reclaimOwn', async () => {
    const test = setup()
    await test.add('a')
    await readAndDie(test, 'me')
    await test.add('new')
    const { handled } = test.start({
      consumerId: 'me',
      leaseMs: 60_000,
      reclaimOwn: false
    })
    await vi.waitFor(() => expect(handled).toEqual(['new']))
    expect(await test.deliveries()).toContain(1)
  })

  it('takes over the messages of another consumer after their lease', async () => {
    const test = setup()
    await test.add('a')
    await readAndDie(test, 'other')
    const { handled } = test.start({ leaseMs: 1_000 })
    await sleep(500)
    expect(handled).toEqual([])
    await vi.waitFor(() => expect(handled).toEqual(['a']), 5_000)
    await test.allAcked()
  })

  it('starts a loop that ended again', async () => {
    const { add, start, allAcked } = setup()
    vi.spyOn(Stream.prototype, 'process').mockRejectedValueOnce(
      new Error('broken')
    )
    const { lines, handled } = start()
    await add('a')
    await vi.waitFor(() => expect(handled).toEqual(['a']), 5_000)
    await allAcked()
    expect(lines.join('\n')).toMatch(/error: .* failed, restarting in/)
  })
})

describe('stopping', () => {
  it('finishes and acknowledges the batch in progress', async () => {
    const { add, start, pending } = setup()
    await add('a')
    const started = pDefer<void>()
    const release = pDefer<void>()
    const controller = new AbortController()
    const { done, batches } = start({
      signal: controller.signal,
      handler: () => {
        started.resolve()
        return release.promise
      }
    })
    await started.promise
    await add('later')
    controller.abort()
    await sleep(200)
    expect(batches).toEqual([])
    release.resolve()
    await done
    expect(batches).toMatchObject([{ ok: 1, failed: 0, stopped: 0 }])
    expect(await pending()).toBe(0)
  })

  it('leaves a batch waiting for a retry pending, unfailed', async () => {
    const { add, start, pending, dead } = setup()
    await add('a', 'b')
    const onTransient = vi.fn()
    const consumer = start({
      backoffMaxMs: 60_000,
      onTransient,
      handler: () => {
        throw new TransientError('down', { outage: true })
      }
    })
    await vi.waitFor(() => expect(onTransient).toHaveBeenCalled())
    await consumer.stop()
    expect(consumer.batches).toMatchObject([{ ok: 0, failed: 0, stopped: 2 }])
    expect(await pending()).toBe(2)
    expect(await dead()).toEqual([])
    expect(consumer.lines.filter((x) => x.startsWith('error'))).toEqual([])
  })

  it('gives up on a handler that takes too long', async () => {
    const { add, start, pending } = setup()
    await add('a')
    const started = pDefer<void>()
    const { stop, lines } = start({
      shutdownTimeoutMs: 200,
      handler: () => {
        started.resolve()
        return new Promise(() => {})
      }
    })
    await started.promise
    await stop()
    expect(lines.join('\n')).toMatch(/warn: .*still in progress after 0\.2s/)
    expect(await pending()).toBe(1)
  })

  it('does nothing when the signal had already aborted', async () => {
    const { add, start, admin, key } = setup()
    await add('a')
    const { done } = start({ signal: AbortSignal.abort() })
    await done
    expect(await admin.xinfo('GROUPS', key)).toEqual([])
  })

  it('installs no signal handlers', async () => {
    const count = () =>
      process.listenerCount('SIGTERM') + process.listenerCount('SIGINT')
    const before = count()
    const { start } = setup()
    const { stop } = start()
    await sleep(100)
    expect(count()).toBe(before)
    await stop()
  })
})

describe('Redis connections', () => {
  /** A TCP proxy in front of Redis that can be cut, or stop answering. */
  async function setupProxy() {
    const { hostname, port } = new URL(REDIS_URL)
    const sockets = new Set<net.Socket>()
    const upstreams = new Set<net.Socket>()
    let hanging = false
    let server: net.Server
    const listen = (on: number) =>
      new Promise<void>((resolve) => {
        server = net.createServer((client) => {
          const upstream = net.connect(Number(port || 6379), hostname)
          for (const socket of [client, upstream]) {
            sockets.add(socket)
            socket.on('close', () => sockets.delete(socket))
            socket.on('error', () => {})
          }
          upstreams.add(upstream)
          client.pipe(upstream, { end: false })
          upstream.pipe(client, { end: false })
          client.on('close', () => upstream.destroy())
          upstream.on('close', () => hanging || client.destroy())
        })
        server.listen(on, '127.0.0.1', resolve)
      })
    await listen(0)
    const proxyPort = (server!.address() as net.AddressInfo).port
    const cut = async () => {
      const closed = new Promise((resolve) => server.close(resolve))
      for (const socket of sockets) socket.destroy()
      await closed
    }
    cleanups.push(cut)
    return {
      url: `redis://127.0.0.1:${proxyPort}`,
      cut,
      restore: () => listen(proxyPort),
      /** The open connections stay open but dead; new ones work. */
      hang: () => {
        hanging = true
        for (const upstream of upstreams) upstream.destroy()
      }
    }
  }

  it('survive a Redis outage', async () => {
    const proxy = await setupProxy()
    const { add, start, allAcked } = setup()
    const { handled } = start({
      createRedis: (options) => new Redis(proxy.url, options)
    })
    await add('before')
    await vi.waitFor(() => expect(handled).toEqual(['before']))
    await proxy.cut()
    await add('during')
    await sleep(500)
    await proxy.restore()
    await vi.waitFor(() => expect(handled).toEqual(['before', 'during']), 8_000)
    await allAcked()
  })

  it('survive a node that vanished without closing them', async () => {
    const proxy = await setupProxy()
    const { add, start } = setup()
    const { handled, lines } = start({
      createRedis: (options) =>
        new Redis(proxy.url, {
          ...options,
          // 1 s, longer than a blocking read with this lease
          socketTimeout: options.socketTimeout - 15_000
        }),
      leaseMs: 1_000
    })
    await add('before')
    await vi.waitFor(() => expect(handled).toEqual(['before']))
    proxy.hang()
    await add('after')
    await vi.waitFor(() => expect(handled).toContain('after'), 8_000)
    expect(lines.join('\n')).toMatch(/warn: test: Redis connection error/)
  })

  it('do not keep the consumer from stopping while Redis is down', async () => {
    const proxy = await setupProxy()
    const { add, start } = setup()
    const clients: Redis[] = []
    const release = pDefer<void>()
    const { stop, handled, lines } = start({
      createRedis: (options) => {
        const redis = new Redis(proxy.url, {
          ...options,
          retryStrategy: () => 60_000
        })
        clients.push(redis)
        return redis
      },
      handler: async (payloads) => {
        handled.push(...payloads.map((x) => x.id))
        await release.promise
      }
    })
    await add('a')
    await vi.waitFor(() => expect(handled).toEqual(['a']))
    await proxy.cut()
    release.resolve()
    await stop()
    expect(lines.join('\n')).toMatch(/warn: .*without an answer from Redis/)
    await vi.waitFor(() =>
      expect(clients.map((x) => x.status)).toEqual(clients.map(() => 'end'))
    )
  })
})

describe('idle consumers', () => {
  it('are removed, unless they have messages pending', async () => {
    const { admin, key, add, start, consumers } = setup()
    await add('a')
    await admin.xgroup('CREATE', key, 'g', '0')
    await admin.xreadgroup('GROUP', 'g', 'busy', 'STREAMS', key, '>')
    await admin.xgroup('CREATECONSUMER', key, 'g', 'dead')
    const { lines } = start({
      consumerId: 'me',
      leaseMs: 60_000,
      idleConsumerMs: 300
    })
    await vi.waitFor(async () => expect(await consumers()).toContain('me'))
    await vi.waitFor(async () =>
      expect(await consumers()).not.toContain('dead')
    )
    // `me` is idle too, in a blocking read
    await sleep(700)
    expect((await consumers()).sort()).toEqual(['busy', 'me'])
    expect(lines.join('\n')).toMatch(/removed 1 idle consumer\(s\) of g: dead/)
  })

  it('stay with removeIdle: false', async () => {
    const { admin, key, start, consumers } = setup()
    await admin.xgroup('CREATE', key, 'g', '0', 'MKSTREAM')
    await admin.xgroup('CREATECONSUMER', key, 'g', 'dead')
    start({ removeIdle: false, idleConsumerMs: 50 })
    await sleep(500)
    expect(await consumers()).toContain('dead')
  })
})

describe('Stream.process()', () => {
  it('logs to console.error unless given a logger', async () => {
    const { name, admin, key } = setup()
    const consoleError = vi.spyOn(console, 'error').mockReturnValue(undefined)
    const logger = { error: vi.fn() }
    await admin.xadd(key, '*', 'data', '{not json')
    const run = async (group: string, options: object) => {
      const controller = new AbortController()
      const stream = new Stream<Data>({
        name,
        createRedis: () => new Redis(REDIS_URL),
        ...options
      })
      const done = stream.process(
        {
          signal: controller.signal,
          consumerGroup: group,
          startFrom: StartFrom.Oldest
        },
        async () => {}
      )
      await vi.waitFor(async () => {
        const reply = await admin.xinfo('GROUPS', key)
        expect(JSON.stringify(reply)).toMatch(
          new RegExp(
            `"${group}","consumers",1,"pending",0,"last-delivered-id","[1-9]`
          )
        )
      })
      controller.abort()
      await done
    }
    await run('g1', { logger })
    expect(logger.error).toHaveBeenCalledTimes(1)
    expect(consoleError).not.toHaveBeenCalled()
    await run('g2', {})
    expect(consoleError).toHaveBeenCalledTimes(1)
  })
})
