import type { Redis } from 'ioredis'

/** How long a connection may wait for an answer beyond a blocking read. */
export const SOCKET_TIMEOUT_MS = 15_000

export type ResilientRedisOptions = {
  maxRetriesPerRequest: null
  socketTimeout: number
}

/**
 * ioredis options for a connection that survives Redis restarts and failovers:
 *
 * - `maxRetriesPerRequest: null`: commands wait for the reconnect instead of
 *   failing.
 * - `socketTimeout`: a connection that gets no answer for this long is dropped
 *   and reconnected. Without it, a connection to a node that vanished without
 *   closing it hangs until the kernel gives up (about 15 minutes). It must be
 *   longer than any command takes, so pass the longest time a command blocks.
 */
export function resilientRedisOptions(
  longestBlockMs = 0
): ResilientRedisOptions {
  return {
    maxRetriesPerRequest: null,
    socketTimeout: longestBlockMs + SOCKET_TIMEOUT_MS
  }
}

/**
 * Closes a client for good, rejecting the commands still waiting on it.
 * ioredis' disconnect() doesn't do that for a client that is waiting to
 * reconnect: its queued commands would never settle. That client gets one last
 * connection attempt instead, which flushes its queue whether it succeeds (then
 * it's closed) or fails.
 */
export function closeRedis(redis: Redis) {
  // Disconnecting a closed client would start a timer that nothing clears.
  if (redis.status === 'end') return
  redis.options.retryStrategy = () => null
  const wasReconnecting = redis.status === 'reconnecting'
  redis.disconnect()
  if (wasReconnecting) {
    redis.once('ready', () => redis.disconnect())
    redis.connect().catch(() => {})
  }
}
