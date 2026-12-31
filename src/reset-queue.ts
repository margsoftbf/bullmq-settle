import type { Queue } from 'bullmq';
import { WaitTimeoutError } from './errors.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import { removeLeftovers } from './internal/remove-leftovers.js';
import { settleWithin } from './internal/settle-within.js';
import { forgetWorkerError } from './internal/worker-errors.js';
import type { WaitOptions } from './types.js';

type ResettableQueue = Pick<
  Queue,
  | 'name'
  | 'isPaused'
  | 'pause'
  | 'resume'
  | 'obliterate'
  | 'getActiveCount'
  | 'getJobs'
  | 'removeRateLimitKey'
>;

const RESUME_TIMEOUT = 1_000;

const tryObliterate = async (queue: ResettableQueue): Promise<boolean> => {
  try {
    await queue.obliterate();
    return true;
  } catch (error) {
    if ((await queue.getActiveCount()) > 0) return false;
    throw error;
  }
};

const emptyQueue = async (
  queue: ResettableQueue,
  signal: AbortSignal,
): Promise<CheckResult<void>> => {
  const activeCount = await queue.getActiveCount();
  if (activeCount > 0) return { done: false, reason: `${activeCount} active` };

  signal.throwIfAborted();
  await removeLeftovers(queue, signal);
  signal.throwIfAborted();
  const isEmpty = await tryObliterate(queue);
  return isEmpty
    ? { done: true, value: undefined }
    : { done: false, reason: 'a job became active during the reset' };
};

export const resetQueue = async (
  queue: ResettableQueue,
  options: WaitOptions = {},
): Promise<void> => {
  let wasPaused: boolean | undefined;

  const check = async (signal: AbortSignal): Promise<CheckResult<void>> => {
    wasPaused ??= await queue.isPaused();
    signal.throwIfAborted();
    await queue.pause();
    return emptyQueue(queue, signal);
  };

  try {
    await pollUntil(
      check,
      options,
      (reason, timeout) =>
        new WaitTimeoutError(
          `Queue "${queue.name}" could not be reset within ${timeout} ms: ${reason}`,
        ),
    );
  } catch (error) {
    if (wasPaused === false) {
      await settleWithin(
        queue.resume().catch(() => undefined),
        RESUME_TIMEOUT,
      );
    }
    throw error;
  }
  forgetWorkerError(queue);
};
