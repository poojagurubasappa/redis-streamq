import type { BackoffOptions } from "./types.ts";

/** The default backoff used when none is configured. */
export const DEFAULT_BACKOFF: BackoffOptions = {
  type: "exponential",
  delay: 1000,
  maxDelay: 30_000,
};

/**
 * Computes the delay (in milliseconds) to wait before the next attempt.
 *
 * @param backoff   The strategy to apply.
 * @param attemptsMade  Number of attempts already made (>= 1 when retrying).
 * @returns Non-negative integer delay in milliseconds.
 */
export function computeBackoff(
  backoff: BackoffOptions,
  attemptsMade: number,
): number {
  const safeAttempt = Math.max(1, Math.floor(attemptsMade));
  const base = Math.max(0, backoff.delay);

  let delay: number;
  if (backoff.type === "exponential") {
    delay = base * 2 ** (safeAttempt - 1);
  } else {
    delay = base;
  }

  if (!Number.isFinite(delay)) {
    delay = backoff.maxDelay ?? base;
  }
  if (backoff.maxDelay != null) {
    delay = Math.min(delay, backoff.maxDelay);
  }
  return Math.max(0, Math.round(delay));
}
