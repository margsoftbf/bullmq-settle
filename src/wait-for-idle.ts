import { WaitTimeoutError } from './errors.js';
import { assertOneOf } from './internal/assert-one-of.js';
import { diagnoseQueue } from './internal/diagnose-queue.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import {
  DELAYED_JOBS_MODES,
  describeUnfinishedJobs,
  type DelayedJobs,
} from './internal/unfinished-jobs.js';
import type { InspectableQueue, WaitOptions } from './types.js';

export interface WaitForIdleOptions extends WaitOptions {
  delayedJobs?: DelayedJobs;
}

interface BusyQueue {
  queue: InspectableQueue;
  unfinished: string;
}

const findBusyQueue = async (
  queues: InspectableQueue[],
  delayedJobs: DelayedJobs,
  signal: AbortSignal,
): Promise<BusyQueue | undefined> => {
  for (const queue of queues) {
    const unfinished = await describeUnfinishedJobs(queue, delayedJobs, signal);
    if (unfinished) return { queue, unfinished };
  }
  return undefined;
};

export const waitForIdle = async (
  target: InspectableQueue | InspectableQueue[],
  { delayedJobs = 'wait', ...options }: WaitForIdleOptions = {},
): Promise<void> => {
  assertOneOf('delayedJobs', delayedJobs, DELAYED_JOBS_MODES);
  const queues = [target].flat();
  if (queues.length === 0) throw new TypeError('waitForIdle needs at least one queue');
  let busy: BusyQueue | undefined;

  const check = async (signal: AbortSignal): Promise<CheckResult<void>> => {
    // Work can move to a queue that was already checked in this round. In a chain of N queues it can
    // slip past at most N - 1 rounds, so N idle rounds in a row prove that nothing is left.
    for (let round = 0; round < queues.length; round += 1) {
      busy = await findBusyQueue(queues, delayedJobs, signal);
      if (busy) {
        return { done: false, reason: `queue "${busy.queue.name}" has ${busy.unfinished}` };
      }
    }
    return { done: true, value: undefined };
  };

  await pollUntil(check, options, async (reason, timeout) => {
    if (busy) {
      const hints = await diagnoseQueue(busy.queue);
      return new WaitTimeoutError(`Not idle within ${timeout} ms: ${reason}${hints}`);
    }
    const names = queues.map(({ name }) => `"${name}"`).join(', ');
    return new WaitTimeoutError(`Not idle within ${timeout} ms: ${reason} (queues: ${names})`);
  });
};
