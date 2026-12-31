import { settleWithin } from './settle-within.js';
import type { WaitOptions } from '../types.js';

export type CheckResult<T> = { done: true; value: T } | { done: false; reason: string };

// Vitest and Jest stop a test after 5 seconds by default. The helpers have to give up earlier, or their
// explanation would never be shown.
export const DEFAULT_TIMEOUT = 4_000;
const DEFAULT_INTERVAL = 20;
const LAST_CHECK_GRACE = 100;

export const assertPositive = (name: string, value: number): void => {
  if (!Number.isFinite(value) || value <= 0) {
    throw new RangeError(`"${name}" must be a positive number of milliseconds, got ${value}`);
  }
};

export const resolveWaitOptions = ({
  timeout = DEFAULT_TIMEOUT,
  interval = DEFAULT_INTERVAL,
}: WaitOptions): Required<WaitOptions> => {
  assertPositive('timeout', timeout);
  assertPositive('interval', interval);
  return { timeout, interval };
};

const sleep = (duration: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, duration);
  });

export const pollUntil = async <T>(
  check: (signal: AbortSignal) => Promise<CheckResult<T>>,
  options: WaitOptions,
  createTimeoutError: (reason: string, timeout: number) => Error | Promise<Error>,
): Promise<T> => {
  const { timeout, interval } = resolveWaitOptions(options);
  const abandoned = new AbortController();
  const deadline = performance.now() + timeout;
  const remaining = (): number => Math.max(deadline - performance.now(), 0);
  let reason = 'Redis did not respond';

  try {
    for (;;) {
      const isLastCheck = remaining() === 0;
      const budget = Math.max(remaining(), LAST_CHECK_GRACE);
      const result = await settleWithin(check(abandoned.signal), budget);
      if (result?.done) return result.value;
      if (result) reason = result.reason;
      if (isLastCheck || !result) break;
      await sleep(Math.min(interval, remaining()));
    }
  } finally {
    // A check that outlived its time budget must not act on the queue any more.
    abandoned.abort();
  }
  throw await createTimeoutError(reason, timeout);
};
