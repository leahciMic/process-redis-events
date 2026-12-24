/**
 * Where a consumer writes its log lines. `error` is the error a line is about,
 * passed as is so a logger can keep its stack and causes. `console` fits.
 */
export type Logger = {
  debug: (message: string, error?: unknown) => void
  info: (message: string, error?: unknown) => void
  warn: (message: string, error?: unknown) => void
  error: (message: string, error?: unknown) => void
}
