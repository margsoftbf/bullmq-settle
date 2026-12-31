import { formatTimeline } from '../timeline.js';
import type { InspectableQueue } from '../types.js';
import { readEventLog } from './event-log.js';
import { settleWithin } from './settle-within.js';
import { getLastWorkerError } from './worker-errors.js';

const DIAGNOSIS_TIMEOUT = 500;
const MAX_LISTED_EVENTS = 15;

// 'paused' exists only in BullMQ 5.
const RUNNABLE_STATES = ['waiting', 'prioritized', 'paused'];
const PENDING_STATES = [...RUNNABLE_STATES, 'delayed'];

const readStates = async (queue: InspectableQueue, jobIds?: string[]): Promise<string[]> => {
  if (jobIds) return Promise.all(jobIds.map((jobId) => queue.getJobState(jobId)));
  const counts = Object.entries(await queue.getJobCounts());
  return counts.filter(([, count]) => count > 0).map(([state]) => state);
};

const describeRateLimit = async (queue: InspectableQueue): Promise<string> => {
  const limitedFor = await queue.getRateLimitTtl();
  // The time runs from the first job of a period, even if the limit is not reached, and only the worker
  // knows its limit. While another job is active, this one may just wait for a free worker.
  if (limitedFor <= 0 || (await queue.getJobCountByTypes('active')) > 0) return '';
  return ` (the queue may be rate limited for another ${limitedFor} ms)`;
};

const describeBlockedQueue = async (queue: InspectableQueue, states: string[]): Promise<string> => {
  if (await queue.isPaused()) return ' (the queue is paused)';
  if ((await queue.getWorkersCount()) === 0) return ' (no worker is connected to the queue)';
  return states.some((state) => RUNNABLE_STATES.includes(state)) ? describeRateLimit(queue) : '';
};

const describeWorkerError = (queue: InspectableQueue): string => {
  const error = getLastWorkerError(queue);
  return error ? ` (the last worker error in this queue: ${error.message})` : '';
};

// The state of the queue explains only jobs that no worker has taken yet.
const findCause = async (queue: InspectableQueue, jobIds?: string[]): Promise<string> => {
  const states = await readStates(queue, jobIds);
  const isPending = states.some((state) => PENDING_STATES.includes(state));
  if (!isPending && !states.includes('active')) return '';
  const blocker = isPending ? await describeBlockedQueue(queue, states) : '';
  return blocker || describeWorkerError(queue);
};

const describeHistory = async (queue: InspectableQueue, jobId?: string): Promise<string> => {
  const history = await readEventLog(queue, DIAGNOSIS_TIMEOUT);
  const events = history.filter((event) => jobId === undefined || event.jobId === jobId);
  if (events.length === 0) return '';
  const recent = events.slice(-MAX_LISTED_EVENTS);
  const title = recent.length < events.length ? `Last ${recent.length} events` : 'Timeline';
  return `\n${title}:\n${formatTimeline(recent)}`;
};

// The hints are optional: some Redis providers block CLIENT LIST, and Redis itself may be down.
const settleHint = async (hint: Promise<string>): Promise<string> =>
  (await settleWithin(
    hint.catch(() => ''),
    DIAGNOSIS_TIMEOUT,
  )) ?? '';

export const describeCause = (queue: InspectableQueue, jobIds?: string[]): Promise<string> =>
  settleHint(findCause(queue, jobIds));

export const diagnoseQueue = async (queue: InspectableQueue, jobId?: string): Promise<string> => {
  const [cause, history] = await Promise.all([
    describeCause(queue, jobId === undefined ? undefined : [jobId]),
    settleHint(describeHistory(queue, jobId)),
  ]);
  return `${cause}${history}`;
};
