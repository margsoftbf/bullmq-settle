import type { Job, JobState } from 'bullmq';
import { diagnoseQueue } from './internal/diagnose-queue.js';
import { WaitTimeoutError } from './errors.js';
import { resolveJobId } from './internal/job-id.js';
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

  const check = async (): Promise<CheckResult<J>> => {
    const state = await queue.getJobState(jobId);
    if (state === 'unknown') return { done: false, reason: 'no such job in the queue' };
    if (!expectedStates.includes(state)) {
      return { done: false, reason: `its state is "${state}"` };
    }
    const current = await queue.getJob(jobId);
    return current
      ? { done: true, value: current }
      : { done: false, reason: 'the job was removed from the queue' };
  };

  return pollUntil(
    check,
    options,
    async (reason, timeout) =>
      new WaitTimeoutError(
        `Job ${jobId} in queue "${queue.name}" did not become ${expectedStates.join(' or ')} within ${timeout} ms: ${reason}${await diagnoseQueue(queue, jobId)}`,
      ),
  );
};
