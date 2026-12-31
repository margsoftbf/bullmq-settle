import type { Job, JobState } from 'bullmq';
import { diagnoseQueue } from './internal/diagnose-queue.js';
import { JobFailedError, WaitTimeoutError } from './errors.js';
import { resolveJobId } from './internal/job-id.js';
import { createOutcomeReader } from './internal/job-outcome.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import type { InspectableQueue, WaitOptions } from './types.js';

export const waitForJobState = async <J extends Job>(
  queue: InspectableQueue<J>,
  job: J | string,
  expected: JobState | JobState[],
  options: WaitOptions = {},
): Promise<J> => {
  const jobId = resolveJobId(queue, job);
  const expectedStates: string[] = [expected].flat();
  if (expectedStates.length === 0) throw new TypeError('waitForJobState needs at least one state');

  const reader = createOutcomeReader(queue, jobId);

  const assertNotFailed = async (signal: AbortSignal): Promise<void> => {
    const { outcome } = await reader.read(signal);
    if (outcome?.status === 'failed') throw new JobFailedError(queue.name, jobId, outcome.failure);
  };

  const check = async (signal: AbortSignal): Promise<CheckResult<J>> => {
    const state = await queue.getJobState(jobId);
    if (expectedStates.includes(state)) {
      const current = await queue.getJob(jobId);
      return current
        ? { done: true, value: current }
        : { done: false, reason: 'the job was removed from the queue' };
    }
    const mayHaveFailed = state === 'failed' || state === 'unknown';
    if (mayHaveFailed && !expectedStates.includes('failed')) await assertNotFailed(signal);
    const reason = state === 'unknown' ? 'no such job in the queue' : `its state is "${state}"`;
    return { done: false, reason };
  };

  try {
    return await pollUntil(
      check,
      options,
      async (reason, timeout) =>
        new WaitTimeoutError(
          `Job ${jobId} in queue "${queue.name}" did not become ${expectedStates.join(' or ')} within ${timeout} ms: ${reason}${await diagnoseQueue(queue, jobId)}`,
        ),
    );
  } finally {
    await reader.close();
  }
};
