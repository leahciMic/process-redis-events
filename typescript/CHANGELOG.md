# Changelog (TypeScript)

## Unreleased

- New: `BatchConsumer`, the counterpart of the Python library's: batches with a result per message, a failed batch
  retried one message at a time, transient failures retried in place (no delivery used up, 15 min window) and outages
  waited out, a stable consumer name (`STREAM_CONSUMER_NAME`) that takes over its own pending messages on start, removal
  of idle consumers, Redis connections that survive a node that vanished, a stop that waits for the batches in progress,
  and a loop that ended started again. Classification of errors, logger, hooks and signal are the caller's.
- New: `TransientError`, `ShutdownError`, `isTransientError`, `isOutageError`, `retryTransient`, `backoffDelay`, `sleep`,
  `consumerName`, `resilientRedisOptions`, `installSignalHandlers`.
- New options, unchanged behaviour without them: `Stream`'s `logger` (default `console`), and `process()`'s `blockMs`
  (longest blocking read) and `reclaimOwn` (start with the messages already pending for `consumerId`).
