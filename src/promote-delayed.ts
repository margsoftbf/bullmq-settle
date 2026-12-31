import type { Job, Queue } from 'bullmq';
import { listJobs } from './internal/find-jobs.js';
import type { InspectableQueue } from './types.js';

type PromotableJob = Pick<Job, 'isDelayed' | 'promote'>;

export const promoteIfDelayed = async (job: PromotableJob, signal?: AbortSignal): Promise<void> => {
  signal?.throwIfAborted();
  try {
    await job.promote();
  } catch (error) {
    // The delay may have ended between reading the job and promoting it.
    if (await job.isDelayed()) throw error;
  }
};

export const promoteById = async (
  queue: InspectableQueue,
  jobId: string,
  signal: AbortSignal,
): Promise<void> => {
  const job = await queue.getJob(jobId);
  if (job && (await job.isDelayed())) await promoteIfDelayed(job, signal);
};

// A scheduled job that has already started once is waiting for a retry, not for its next run.
export const isFutureRun = (job: Pick<Job, 'repeatJobKey' | 'attemptsStarted'>): boolean =>
  Boolean(job.repeatJobKey) && job.attemptsStarted === 0;

export const promoteDelayed = async (queue: Pick<Queue, 'getJobs'>): Promise<number> => {
  const jobs = await listJobs(queue, ['delayed']);
  const promotable = jobs.filter((job) => !isFutureRun(job));
  await Promise.all(promotable.map((job) => promoteIfDelayed(job)));
  return promotable.length;
};
