import type { JobType } from 'bullmq';
import { isFutureRun, promoteIfDelayed } from '../promote-delayed.js';
import type { InspectableQueue } from '../types.js';
import { listJobs } from './find-jobs.js';

export const DELAYED_JOBS_MODES = ['wait', 'ignore', 'skip'] as const;

export type DelayedJobs = (typeof DELAYED_JOBS_MODES)[number];

const RUNNABLE_STATES: JobType[] = ['waiting', 'prioritized', 'active', 'waiting-children'];

const describeCounts = (counts: Record<string, number>): string | undefined => {
  const unfinished = Object.entries(counts).filter(([, count]) => count > 0);
  if (unfinished.length === 0) return undefined;
  return unfinished.map(([state, count]) => `${count} ${state}`).join(', ');
};

const skipDelayedJobs = async (
  queue: InspectableQueue,
  signal: AbortSignal,
): Promise<string | undefined> => {
  const delayedJobs = await listJobs(queue, ['delayed']);
  const skipped = delayedJobs.filter((job) => !isFutureRun(job));
  await Promise.all(skipped.map((job) => promoteIfDelayed(job, signal)));

  // The counts come from one atomic read made after the list. Any delayed job beyond the listed future
  // runs arrived in the meantime, for example for a retry, so the queue is still busy.
  const counts = await queue.getJobCounts(...RUNNABLE_STATES, 'delayed');
  const { delayed, ...runnable } = counts;
  const futureRunCount = delayedJobs.length - skipped.length;
  return describeCounts(delayed === futureRunCount ? runnable : counts);
};

export const describeUnfinishedJobs = async (
  queue: InspectableQueue,
  delayedJobs: DelayedJobs,
  signal: AbortSignal,
): Promise<string | undefined> => {
  if (delayedJobs === 'skip') return skipDelayedJobs(queue, signal);
  const states: JobType[] =
    delayedJobs === 'ignore' ? RUNNABLE_STATES : [...RUNNABLE_STATES, 'delayed'];
  return describeCounts(await queue.getJobCounts(...states));
};
