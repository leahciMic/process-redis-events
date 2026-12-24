export { Stream } from './stream.js'
export { StartFrom } from './lib/constants.js'
export { type StreamEvent } from './lib/StreamEvent.js'
export { type QueueItem } from './lib/QueueItem.js'
export {
  BatchConsumer,
  type BatchConsumerOptions,
  type BatchInfo,
  type BatchResult
} from './BatchConsumer.js'
export { type Logger } from './lib/Logger.js'
export { CONSUMER_NAME_ENV, consumerName } from './lib/consumerName.js'
export { installSignalHandlers } from './lib/installSignalHandlers.js'
export {
  resilientRedisOptions,
  type ResilientRedisOptions
} from './lib/resilientRedis.js'
export {
  BACKOFF_MAX_MS,
  backoffDelay,
  isOutageError,
  isTransientError,
  retryTransient,
  ShutdownError,
  sleep,
  TransientError,
  type RetryInfo,
  type RetryOptions
} from './lib/retry.js'
