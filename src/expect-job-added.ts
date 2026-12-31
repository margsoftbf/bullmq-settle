import type { Job } from 'bullmq';
import { JobNotAddedError } from './errors.js';
import {
  describeExpectation,
  describeJobs,
  filterJobs,
  listJobs,
  type JobMatch,
} from './internal/find-jobs.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import type { InspectableQueue, WaitOptions } from './types.js';

export interface ExpectJobAddedOptions extends WaitOptions, JobMatch {}

const DEFAULT_TIMEOUT = 1_000;

export const expectJobAdded = async <J extends Job>(
  queue: InspectableQueue<J>,
  name: string,
  { timeout = DEFAULT_TIMEOUT, interval, ...match }: ExpectJobAddedOptions = {},
): Promise<J> => {
  const check = async (): Promise<CheckResult<J>> => {
    const jobs = await listJobs(queue);
    const [job] = filterJobs(jobs, name, match);
    return job ? { done: true, value: job } : { done: false, reason: describeJobs(jobs, match) };
  };

  return pollUntil(
    check,
    { timeout, interval },
    (reason) =>
      new JobNotAddedError(
        `Expected ${describeExpectation(name, match)} in queue "${queue.name}", but ${reason}`,
      ),
  );
};
