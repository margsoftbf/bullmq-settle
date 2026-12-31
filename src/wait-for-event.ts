import type { Job } from 'bullmq';
import { WaitTimeoutError } from './errors.js';
import { diagnoseQueue } from './internal/diagnose-queue.js';
import { openEventLog, type QueueEvent, type QueueEventName } from './internal/event-log.js';
import { describeExpected } from './internal/find-jobs.js';
import { resolveJobId } from './internal/job-id.js';
import { matchesPartial } from './internal/matches-partial.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import type { InspectableQueue, WaitOptions } from './types.js';

export interface WaitForEventOptions extends WaitOptions {
  job?: Job | string;
  payload?: unknown;
}

export const waitForEvent = async (
  queue: InspectableQueue,
  name: QueueEventName,
  { job, payload, ...options }: WaitForEventOptions = {},
): Promise<QueueEvent> => {
  const jobId = job === undefined ? undefined : resolveJobId(queue, job);
  const expectation = [
    `"${name}"`,
    jobId === undefined ? '' : ` of job ${jobId}`,
    payload === undefined ? '' : ` with ${describeExpected(payload)}`,
  ].join('');
  const log = openEventLog(queue);

  const isExpected = (event: QueueEvent): boolean =>
    event.name === name &&
    (jobId === undefined || event.jobId === jobId) &&
    matchesPartial(event.payload, payload);

  const check = (): Promise<CheckResult<QueueEvent>> => {
    const event = log.events().find(isExpected);
    return Promise.resolve(
      event
        ? { done: true, value: event }
        : { done: false, reason: log.lastError()?.message ?? 'there was no such event' },
    );
  };

  try {
    return await pollUntil(
      check,
      options,
      async (reason, timeout) =>
        new WaitTimeoutError(
          `Event ${expectation} did not appear in queue "${queue.name}" within ${timeout} ms: ${reason}${await diagnoseQueue(queue, jobId)}`,
        ),
    );
  } finally {
    await log.close();
  }
};
