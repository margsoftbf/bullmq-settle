import type { JobType } from 'bullmq';
import { JobNotAddedError, JobSchedulerNotFoundError, UnexpectedJobError } from '../errors.js';
import { expectJobAdded } from '../expect-job-added.js';
import { expectNoJobAdded } from '../expect-no-job-added.js';
import { assertCount } from '../internal/assert-count.js';
import { assertOneOf } from '../internal/assert-one-of.js';
import { describeExpected } from '../internal/find-jobs.js';
import { expectJobScheduler, type JobSchedulerMatch } from '../job-schedulers.js';
import type { InspectableQueue } from '../types.js';
import { captureMessage } from './capture-message.js';
import type { MatcherContext, MatcherResult } from './types.js';

// 'paused' exists only in BullMQ 5.
const COUNTABLE_STATES: readonly string[] = [
  'waiting',
  'prioritized',
  'delayed',
  'active',
  'waiting-children',
  'completed',
  'failed',
  'wait',
  'paused',
  'repeat',
];

type SchedulerQueue = Parameters<typeof expectJobScheduler>[0];

export async function toHaveJob(
  this: MatcherContext,
  queue: InspectableQueue,
  name: string,
  data?: unknown,
): Promise<MatcherResult> {
  if (this.isNot) {
    const unexpected = await captureMessage(
      expectNoJobAdded(queue, name, { data }),
      UnexpectedJobError,
    );
    return { pass: unexpected !== undefined, message: () => unexpected ?? '' };
  }
  const missing = await captureMessage(expectJobAdded(queue, name, { data }), JobNotAddedError);
  return { pass: missing === undefined, message: () => missing ?? '' };
}

export async function toHaveJobCount(
  this: MatcherContext,
  queue: InspectableQueue,
  count: number,
  state: JobType,
): Promise<MatcherResult> {
  assertOneOf('state', state, COUNTABLE_STATES);
  assertCount('count', count);
  const actual = await queue.getJobCountByTypes(state);
  const negation = this.isNot ? 'not ' : '';
  return {
    pass: actual === count,
    message: () =>
      `Expected queue "${queue.name}" ${negation}to have ${count} ${state} jobs, but it has ${actual}`,
  };
}

export async function toHaveJobScheduler(
  this: MatcherContext,
  queue: SchedulerQueue,
  schedulerId: string,
  expected: JobSchedulerMatch = {},
): Promise<MatcherResult> {
  const missing = await captureMessage(
    expectJobScheduler(queue, schedulerId, expected),
    JobSchedulerNotFoundError,
  );
  return {
    pass: missing === undefined,
    message: () =>
      missing ??
      `Expected no job scheduler "${schedulerId}" ${describeExpected(expected)} in queue "${queue.name}"`,
  };
}
