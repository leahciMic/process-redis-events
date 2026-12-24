import os from 'node:os'

/** Environment variable naming the consumer (wins over the hostname). */
export const CONSUMER_NAME_ENV = 'STREAM_CONSUMER_NAME'

/**
 * A consumer name that survives a restart: `explicit`, else
 * `$STREAM_CONSUMER_NAME`, else `<hostname>-<service>`. `index` adds `-<n>` for
 * parallel consumers of one process. The same rule as the Python library's
 * consumer_name().
 *
 * A consumer's pending messages belong to its name: a process that comes back
 * under the same name takes them over at once, one with a new name waits for
 * their lease to expire. In Kubernetes the hostname is the pod name, which
 * changes on every rollout, so set the variable where only one replica runs at
 * a time. Two live processes must never share a name.
 */
export function consumerName(
  service: string,
  { explicit, index }: { explicit?: string; index?: number } = {}
): string {
  const env = (key: string) => process.env[key]?.trim()
  const name =
    explicit ||
    env(CONSUMER_NAME_ENV) ||
    `${env('HOSTNAME') || os.hostname()}-${service}`
  return index === undefined ? name : `${name}-${index}`
}
