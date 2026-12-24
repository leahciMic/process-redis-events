# process-redis-events (TypeScript)

Processes Redis Stream events with consumer groups. Messages are leased, retried and, when they keep failing, moved to
a dead letter queue. The Python package in `../python` reads and writes the same format
(`../fixtures/stream-format.json`).

```bash
npm install process-redis-events ioredis
```

Tested with Redis 7.2 and 8, and ioredis 5 and 6.

## One message at a time (`Stream`)

```ts
import { Redis } from 'ioredis'
import { Stream } from 'process-redis-events'

const stream = new Stream<{ id: string }>({
  name: 'orders', // stream:orders
  createRedis: () => new Redis()
})
await stream.add({ id: '1' })

const controller = new AbortController()
await stream.process(
  {
    signal: controller.signal,
    consumerGroup: 'mailer',
    shouldRetry: (attempts) => attempts < 3
  },
  async ({ data }) => {
    console.log(data.id)
  }
)
```

## In batches (`BatchConsumer`)

For a service that consumes a stream until it's told to stop:

```ts
import { Redis } from 'ioredis'
import {
  BatchConsumer,
  installSignalHandlers,
  TransientError
} from 'process-redis-events'

const controller = new AbortController()
installSignalHandlers(controller) // SIGTERM and SIGINT

const consumer = new BatchConsumer<{ id: string }>({
  stream: 'orders',
  consumerGroup: 'indexer',
  service: 'indexer', // in log lines and the consumer's name
  createRedis: (options) => new Redis('redis://localhost', options),
  batchSize: 500,
  leaseMs: 30_000,
  maxAttempts: 3,
  signal: controller.signal,
  handler: async (orders) => {
    const response = await fetch('https://search.example/bulk', {
      method: 'POST',
      body: JSON.stringify(orders)
    })
    if (response.status === 429 || response.status >= 500) {
      throw new TransientError(`the search index answered ${response.status}`)
    }
    const { errors } = (await response.json()) as { errors: (string | null)[] }
    return errors.map((error) => (error === null ? null : new Error(error)))
  }
})
await consumer.run() // resolves once stopped
```

- **Results.** Return nothing if the whole batch succeeded, or an array with an error (or `null`/`undefined`) per
  message. Throw if the batch as a whole failed. Handlers must be idempotent: a message can be delivered more than once.
- **Permanent failures.** After a batch that threw, its messages are retried one at a time, `isolationConcurrency` (4)
  at once, so a poison message fails alone. A failed message is delivered again after `leaseMs`, and goes to
  `stream:dlq:<name>` after `maxAttempts` deliveries.
- **Transient failures** are retried in place, the whole batch, with capped and jittered backoff. The batch stays
  leased, nothing more is read and no delivery is used up. After `transientMaxMs` (15 minutes) the batch fails without
  being split. An **outage** is waited out for as long as it lasts.
- **What is transient** is up to `isTransient`, and which of those are outages up to `isOutage`. The defaults,
  `isTransientError` and `isOutageError`, know `TransientError`, socket and DNS errors, timeouts and a Redis that is
  loading or failing over. To add your own: `isTransient: (e) => isTransientError(e) || isMyDatabaseDown(e)`.
- **Leases** are extended while a batch is being handled, as long as the handler doesn't block the event loop.
- **Consumer name**: `consumerId`, else `STREAM_CONSUMER_NAME`, else `<hostname>-<service>`, plus `-<n>` with `parallel`
  above 1. On start a consumer takes over what its name left pending at once, a delivery each; messages of other names
  wait for their lease. Two live processes must not share a name: if yours might (a rolling update with a fixed name),
  set `reclaimOwn: false`. Consumers idle for an hour with nothing pending are removed from the group.
- **Redis connections.** Pass the `options` that `createRedis` gets on to ioredis: commands wait for a reconnect rather
  than fail, and a connection to a node that vanished is dropped after about 20 seconds. `resilientRedisOptions()` gives
  the same for your own clients. The consumer closes every client it created.
- **Stopping** (`signal` or `stop()`): nothing more is read, and `run()` resolves once the batches in progress are
  finished and acknowledged, or after `shutdownTimeoutMs` (20 s, plus up to 5 s for Redis to answer). What isn't
  finished stays pending. The consumer never installs signal handlers or exits the process; `installSignalHandlers()`
  does the first when you call it.
- **Hooks:** `onBatch({ ok, failed, stopped, ms })` and `onTransient(error, { attempt, delayMs })` for metrics, and
  `logger` (`debug`, `info`, `warn`, `error`; by default warnings and errors go to `console`). For tracing, wrap the
  body of `handler`.

`retryTransient()`, `backoffDelay()` and `sleep()` are exported for use outside a consumer.

### Differences from the Python `BatchConsumer`

- A failed batch is retried one message at a time instead of in halves.
- A batch is whatever is waiting, up to `batchSize`: there's no `max_wait_s` to let it fill up.
- There's no `Paused` or `should_read`, and no `validate`: a payload that isn't a JSON object fails like any other
  message, rather than going to the dead letter queue at once.
- Outages (`isOutage`) are retried without a time limit.

## Development

```bash
npm ci
docker run -d --rm --name streams-test -p 6390:6379 redis:7.2-alpine
REDIS_URL=redis://127.0.0.1:6390 npm test
npx tsc --noEmit
```
