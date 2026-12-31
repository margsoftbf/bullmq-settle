import { getNextMillis } from 'bullmq';

export interface NextRunsOptions {
  tz?: string;
  from?: Date;
  count?: number;
}

const DEFAULT_COUNT = 5;

const assertArguments = (pattern: string, from: Date, count: number): void => {
  // The cron parser reads an empty pattern as "every minute".
  if (pattern.trim() === '') throw new TypeError('The cron pattern is empty');
  if (Number.isNaN(from.getTime())) throw new RangeError('"from" is not a valid date');
  if (!Number.isInteger(count) || count < 1) {
    throw new RangeError(`"count" must be a positive integer, got ${count}`);
  }
};

const findNextRun = (previous: number, pattern: string, tz?: string): number => {
  let cause: unknown;
  try {
    const next = getNextMillis(previous, { pattern, tz });
    if (next !== undefined) return next;
  } catch (error) {
    cause = error;
  }
  throw new TypeError(
    `"${pattern}"${tz ? ` in time zone "${tz}"` : ''} has no next run${cause instanceof Error ? `: ${cause.message}` : ''}`,
    { cause },
  );
};

export const listNextRuns = (
  pattern: string,
  { tz, from = new Date(), count = DEFAULT_COUNT }: NextRunsOptions = {},
): Date[] => {
  assertArguments(pattern, from, count);
  const runs: Date[] = [];
  let previous = from.getTime();
  while (runs.length < count) {
    previous = findNextRun(previous, pattern, tz);
    runs.push(new Date(previous));
  }
  return runs;
};
