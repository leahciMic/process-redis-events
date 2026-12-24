/**
 * Aborts `controller` on SIGTERM and SIGINT (or `signals`), for consumers that
 * take its signal. Only call it from an application: while the handlers are
 * installed, those signals no longer end the process, which should exit by
 * itself once its consumers have stopped. Returns a function that removes them.
 */
export function installSignalHandlers(
  controller: AbortController,
  signals: readonly NodeJS.Signals[] = ['SIGTERM', 'SIGINT']
): () => void {
  const abort = () => controller.abort()
  for (const signal of signals) process.on(signal, abort)
  return () => {
    for (const signal of signals) process.off(signal, abort)
  }
}
