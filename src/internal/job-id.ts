import type { Job } from 'bullmq';
import type { InspectableQueue } from '../types.js';

export const resolveJobId = (
  queue: Pick<InspectableQueue, 'qualifiedName'>,
  job: Job | string,
): string => {
  const jobId = typeof job === 'string' ? job : job.id;
  if (!jobId) throw new TypeError('Expected a job that has an id, or a non-empty job id');
  // Ids are unique only within a queue, so the same id could silently point to an unrelated job.
  if (typeof job !== 'string' && job.queueQualifiedName !== queue.qualifiedName) {
    throw new TypeError(
      `Job ${jobId} belongs to queue "${job.queueQualifiedName}", not to "${queue.qualifiedName}"`,
    );
  }
  return jobId;
};
