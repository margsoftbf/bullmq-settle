import type { FinishedStatus } from 'bullmq';
import type { JobFailure } from '../errors.js';
import type { InspectableQueue } from '../types.js';
import { openEventLog, type EventLog, type QueueEvent } from './event-log.js';

type JobOutcome =
  { status: 'completed'; returnvalue: unknown } | { status: 'failed'; failure: JobFailure };

type JobReading = { outcome: JobOutcome } | { outcome: undefined; state: string };

interface OutcomeReader {
  read: (signal: AbortSignal) => Promise<JobReading>;
  close: () => Promise<void>;
}

const readStoredOutcome = async (
  queue: InspectableQueue,
  jobId: string,
  state: FinishedStatus,
): Promise<JobOutcome | undefined> => {
  const job = await queue.getJob(jobId);
  // A missing finish time means that the job was retried after its state was read.
  if (!job?.finishedOn) return undefined;
  // The retry may even have finished already, with a different result.
  if ((await queue.getJobState(jobId)) !== state) return undefined;
  if (state === 'completed') return { status: 'completed', returnvalue: job.returnvalue };
  const { attemptsMade, stacktrace } = job;
  // BullMQ leaves the reason undefined for an error with an empty message.
  const failedReason = (job.failedReason as string | undefined) ?? '';
  return {
    status: 'failed',
    failure: { failedReason, attemptsMade, stacktrace: stacktrace ?? [] },
  };
};

const toOutcome = ({ name, payload }: QueueEvent): JobOutcome =>
  name === 'completed'
    ? { status: 'completed', returnvalue: payload.returnvalue }
    : {
        status: 'failed',
        failure: { failedReason: String(payload.failedReason) },
      };

const findOutcome = (events: readonly QueueEvent[], jobId: string): JobOutcome | undefined => {
  // A job that was retried or added again has no result until that run finishes.
  const last = events.findLast(
    ({ name, jobId: id }) =>
      id === jobId && ['completed', 'failed', 'added', 'waiting'].includes(name),
  );
  return last?.name === 'completed' || last?.name === 'failed' ? toOutcome(last) : undefined;
};

export const readOutcome = async (
  queue: InspectableQueue,
  jobId: string,
  readHistory: () => readonly QueueEvent[] | Promise<readonly QueueEvent[]>,
): Promise<JobReading> => {
  const state = await queue.getJobState(jobId);
  if (state === 'completed' || state === 'failed') {
    const stored = await readStoredOutcome(queue, jobId, state);
    if (stored) return { outcome: stored };
  }
  if (state !== 'unknown') return { outcome: undefined, state };

  const logged = findOutcome(await readHistory(), jobId);
  return logged ? { outcome: logged } : { outcome: undefined, state };
};

export const createOutcomeReader = (queue: InspectableQueue, jobId: string): OutcomeReader => {
  let log: EventLog | undefined;

  const read = (signal: AbortSignal): Promise<JobReading> =>
    readOutcome(queue, jobId, () => {
      signal.throwIfAborted();
      log ??= openEventLog(queue);
      return log.events();
    });

  return { read, close: async () => log?.close() };
};
