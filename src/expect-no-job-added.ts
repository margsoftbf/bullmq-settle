import { UnexpectedJobError } from './errors.js';
import {
  describeExpectation,
  describeJobs,
  filterJobs,
  listJobs,
  type JobMatch,
} from './internal/find-jobs.js';
import type { InspectableQueue } from './types.js';

export const expectNoJobAdded = async (
  queue: InspectableQueue,
  name: string,
  match: JobMatch = {},
): Promise<void> => {
  const matching = filterJobs(await listJobs(queue), name, match);
  if (matching.length === 0) return;

  throw new UnexpectedJobError(
    `Expected no ${describeExpectation(name, match)} in queue "${queue.name}", but ${describeJobs(matching, match)}`,
  );
};
