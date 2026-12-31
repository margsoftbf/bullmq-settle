import type { Queue } from 'bullmq';
import { listJobs } from './find-jobs.js';

// Queue.obliterate skips parents that wait for children in other queues and the rate limit.
export const removeLeftovers = async (
  queue: Pick<Queue, 'getJobs' | 'removeRateLimitKey'>,
  signal?: AbortSignal,
): Promise<void> => {
  const parents = await listJobs(queue, ['waiting-children']);
  signal?.throwIfAborted();
  await Promise.all(parents.map((parent) => parent.remove({ removeChildren: false })));
  signal?.throwIfAborted();
  await queue.removeRateLimitKey();
};
