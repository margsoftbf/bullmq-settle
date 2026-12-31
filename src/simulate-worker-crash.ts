import { randomUUID } from 'node:crypto';
import type { Job } from 'bullmq';
import { WaitTimeoutError } from './errors.js';
import { createWorker } from './internal/create-worker.js';
import { resolveWaitOptions } from './internal/poll-until.js';
import { isDoneWithin, settleWithin } from './internal/settle-within.js';
import type { InspectableQueue, WaitOptions } from './types.js';
import { waitForJobState } from './wait-for-job-state.js';

export interface WorkerCrashOptions<J extends Job = Job> extends WaitOptions {
  processor?: (job: J, token: string) => Promise<unknown>;
  maxStalledCount?: number;
}

const LOCK_DURATION = 50;
const CLOSE_TIMEOUT = 1_000;
const DEFAULT_MAX_STALLED_COUNT = 1;

const assertNoWorkers = async (queue: InspectableQueue): Promise<void> => {
  if ((await queue.getWorkersCount()) === 0) return;
  throw new Error(
    `simulateWorkerCrash needs queue "${queue.name}" without workers. Call it before you start one.`,
  );
};

export const simulateWorkerCrash = async <J extends Job>(
  queue: InspectableQueue<J>,
  {
    processor,
    maxStalledCount = DEFAULT_MAX_STALLED_COUNT,
    ...options
  }: WorkerCrashOptions<J> = {},
): Promise<J> => {
  const { timeout, interval } = resolveWaitOptions(options);
  await assertNoWorkers(queue);
  const worker = createWorker(queue, null, {
    lockDuration: LOCK_DURATION,
    stalledInterval: LOCK_DURATION,
    maxStalledCount,
  });

  try {
    const token = randomUUID();
    const abandoned = (await worker.getNextJob(token, { block: false })) as J | undefined;
    if (!abandoned?.id)
      throw new Error(`Queue "${queue.name}" has no job that a worker could take`);
    if (processor && !(await isDoneWithin(processor(abandoned, token), timeout))) {
      throw new WaitTimeoutError(
        `The processor of job ${abandoned.id} in queue "${queue.name}" did not finish within ${timeout} ms`,
      );
    }
    // The result is never saved, exactly as if the process had died just before that. BullMQ gives the
    // job back after its lock expires.
    await worker.startStalledCheckTimer();
    return await waitForJobState(queue, abandoned.id, ['waiting', 'prioritized', 'failed'], {
      timeout,
      interval,
    });
  } finally {
    // The abandoned job does not hold up a graceful close, and a forced one would cut off a stalled check
    // that is still running. Without Redis the graceful close would never end.
    await settleWithin(worker.close(), CLOSE_TIMEOUT);
  }
};
