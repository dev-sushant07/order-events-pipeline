/** Errors that retrying cannot fix (bad address, rejected payload). Go straight to the DLQ. */
export class PermanentError extends Error {}

export type RetryResult = { ok: true; attempts: number } | { ok: false; attempts: number; error: string };

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Exponential backoff with jitter: base, 2x base, 4x base ... each scaled by 0.5-1.5. */
export async function runWithRetry(
  fn: () => Promise<void>,
  opts: { maxAttempts: number; baseDelayMs: number },
  wait: (ms: number) => Promise<unknown> = sleep,
): Promise<RetryResult> {
  for (let attempt = 1; ; attempt++) {
    try {
      await fn();
      return { ok: true, attempts: attempt };
    } catch (err) {
      if (err instanceof PermanentError || attempt >= opts.maxAttempts) {
        return { ok: false, attempts: attempt, error: (err as Error).message };
      }
      await wait(opts.baseDelayMs * 2 ** (attempt - 1) * (0.5 + Math.random()));
    }
  }
}
