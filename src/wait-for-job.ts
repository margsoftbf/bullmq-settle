import type { Job } from 'bullmq';
import { JobFailedError, WaitTimeoutError } from './errors.js';
import { diagnoseQueue } from './internal/diagnose-queue.js';
import { resolveJobId } from './internal/job-id.js';
import { createOutcomeReader } from './internal/job-outcome.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import { promoteById } from './promote-delayed.js';
import type { InspectableQueue, WaitOptions } from './types.js';

export interface WaitForJobOptions extends WaitOptions {
  skipDelays?: boolean;
}

const describeState = (state: string, skipDelays: boolean): string => {
  if (state === 'unknown') return 'no such job in the queue or in its event history';
  const hint = state === 'delayed' && !skipDelays ? ', use skipDelays to run it now' : '';
  return `its state is "${state}"${hint}`;
};

export const waitForJob = async <J extends Job>(
  queue: InspectableQueue<J>,
  job: J | string,
  { skipDelays = false, ...options }: WaitForJobOptions = {},
): Promise<J['returnvalue']> => {
  const jobId = resolveJobId(queue, job);
  const reader = createOutcomeReader(queue, jobId);

  const check = async (signal: AbortSignal): Promise<CheckResult<J['returnvalue']>> => {
    const reading = await reader.read(signal);
    if (!reading.outcome) {
      if (skipDelays && reading.state === 'delayed') await promoteById(queue, jobId, signal);
      return { done: false, reason: describeState(reading.state, skipDelays) };
    }
    if (reading.outcome.status === 'failed') {
      throw new JobFailedError(queue.name, jobId, reading.outcome.failure);
    }
    return { done: true, value: reading.outcome.returnvalue };
  };

  try {
    return await pollUntil(
      check,
      options,
      async (reason, timeout) =>
        new WaitTimeoutError(
          `Job ${jobId} in queue "${queue.name}" did not finish within ${timeout} ms: ${reason}${await diagnoseQueue(queue, jobId)}`,
        ),
    );
  } finally {
    await reader.close();
  }
};
