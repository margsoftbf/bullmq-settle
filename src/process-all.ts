import type { Job } from 'bullmq';
import { createWorker } from './internal/create-worker.js';
import type { ProcessorOf } from './internal/tracked-worker.js';
import { waitForIdle, type WaitForIdleOptions } from './wait-for-idle.js';
import type { InspectableQueue } from './types.js';

export interface ProcessAllOptions extends WaitForIdleOptions {
  concurrency?: number;
}

export interface ProcessAllResult<J extends Job = Job> {
  completed: J[];
  failed: J[];
}

type JobOf<J extends Job> = Job<J['data'], J['returnvalue'], J['name']>;

export const processAll = async <J extends Job>(
  queue: InspectableQueue<J>,
  processor: ProcessorOf<J>,
  { concurrency = 1, delayedJobs = 'skip', ...options }: ProcessAllOptions = {},
): Promise<ProcessAllResult<JobOf<J>>> => {
  const completed: JobOf<J>[] = [];
  const failed: JobOf<J>[] = [];
  const worker = createWorker(queue, processor, { concurrency });
  worker.on('completed', (job, result) => {
    // BullMQ replaces falsy results such as 0 with undefined on the worker's copy of the job.
    job.returnvalue = result;
    completed.push(job);
  });
  worker.on('failed', (job) => {
    if (job?.finishedOn) failed.push(job);
  });

  try {
    await waitForIdle(queue, { delayedJobs, ...options });
  } catch (error) {
    // A stuck job would hold up a graceful close forever.
    await worker.forceClose();
    throw error;
  }
  await worker.close();
  return { completed, failed };
};
