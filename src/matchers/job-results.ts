import { isRegExp } from 'node:util/types';
import type { Job } from 'bullmq';
import { JobFailedError } from '../errors.js';
import { assertCount } from '../internal/assert-count.js';
import { describeExpected } from '../internal/find-jobs.js';
import { resolveJobId } from '../internal/job-id.js';
import { matchesPartial } from '../internal/matches-partial.js';
import { formatTimeline, readEvents } from '../timeline.js';
import type { InspectableQueue } from '../types.js';
import { waitForJob } from '../wait-for-job.js';
import type { MatcherContext, MatcherResult } from './types.js';

type Finish = { status: 'completed'; returnvalue: unknown } | { status: 'failed'; reason: string };

const waitForFinish = async (queue: InspectableQueue, job: Job | string): Promise<Finish> => {
  try {
    return { status: 'completed', returnvalue: await waitForJob(queue, job) };
  } catch (error) {
    if (error instanceof JobFailedError) return { status: 'failed', reason: error.failedReason };
    throw error;
  }
};

const describeFinish = (finish: Finish): string =>
  finish.status === 'completed'
    ? `it completed with ${JSON.stringify(finish.returnvalue)}`
    : `it failed: ${finish.reason || '(empty message)'}`;

const describeJob = (queue: InspectableQueue, job: Job | string, isNot?: boolean): string =>
  `Expected job ${resolveJobId(queue, job)} in queue "${queue.name}" ${isNot ? 'not ' : ''}to`;

const assertReason = (reason: unknown): void => {
  if (reason === undefined || typeof reason === 'string' || isRegExp(reason)) return;
  throw new TypeError('The reason of a failed job must be a string or a RegExp');
};

const matchesReason = (reason: string, expected?: string | RegExp): boolean => {
  if (expected === undefined) return true;
  return typeof expected === 'string' ? reason.includes(expected) : reason.search(expected) !== -1;
};

export async function toHaveCompletedJob(
  this: MatcherContext,
  queue: InspectableQueue,
  job: Job | string,
  returnvalue?: unknown,
): Promise<MatcherResult> {
  const finish = await waitForFinish(queue, job);
  const expectation =
    returnvalue === undefined ? 'complete' : `complete with ${describeExpected(returnvalue)}`;
  return {
    pass: finish.status === 'completed' && matchesPartial(finish.returnvalue, returnvalue),
    message: () =>
      `${describeJob(queue, job, this.isNot)} ${expectation}, but ${describeFinish(finish)}`,
  };
}

export async function toHaveFailedJob(
  this: MatcherContext,
  queue: InspectableQueue,
  job: Job | string,
  reason?: string | RegExp,
): Promise<MatcherResult> {
  assertReason(reason);
  const finish = await waitForFinish(queue, job);
  const expectation = reason === undefined ? 'fail' : `fail with ${String(reason)}`;
  return {
    pass: finish.status === 'failed' && matchesReason(finish.reason, reason),
    message: () =>
      `${describeJob(queue, job, this.isNot)} ${expectation}, but ${describeFinish(finish)}`,
  };
}

export async function toHaveStartedJob(
  this: MatcherContext,
  queue: InspectableQueue,
  job: Job | string,
  times: number,
): Promise<MatcherResult> {
  assertCount('times', times);
  await waitForFinish(queue, job);
  const events = await readEvents(queue, job);
  const actual = events.filter(({ name }) => name === 'active').length;
  return {
    pass: actual === times,
    message: () =>
      `${describeJob(queue, job, this.isNot)} be started ${times} times, but it was started ${actual} times\n${formatTimeline(events)}`,
  };
}

export async function toHaveJobProgress(
  this: MatcherContext,
  queue: InspectableQueue,
  job: Job | string,
  progress: unknown,
): Promise<MatcherResult> {
  if (progress === undefined) throw new TypeError('Expected the progress to look for');
  await waitForFinish(queue, job);
  const events = await readEvents(queue, job);
  const reported = events
    .filter(({ name }) => name === 'progress')
    .map(({ payload }) => payload.data);
  return {
    pass: reported.some((value) => matchesPartial(value, progress)),
    message: () =>
      `${describeJob(queue, job, this.isNot)} report progress ${describeExpected(progress)}, but it reported ${JSON.stringify(reported)}`,
  };
}
