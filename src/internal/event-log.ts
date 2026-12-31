import { QueueEvents, type QueueEventsOptions } from 'bullmq';
import { EventHistoryError } from '../errors.js';
import type { InspectableQueue } from '../types.js';
import { toDisposableConnection } from './connection.js';
import { DEFAULT_TIMEOUT } from './poll-until.js';
import { settleWithin } from './settle-within.js';

const EVENT_NAMES = [
  'added',
  'waiting',
  'delayed',
  'waiting-children',
  'active',
  'progress',
  'stalled',
  'retries-exhausted',
  'completed',
  'failed',
  'removed',
  'deduplicated',
  'duplicated',
] as const;

export type QueueEventName = (typeof EVENT_NAMES)[number];

export interface QueueEvent {
  name: QueueEventName;
  jobId: string;
  timestamp: number;
  payload: Record<string, unknown>;
}

export interface EventLog {
  events: () => readonly QueueEvent[];
  historyRead: Promise<true>;
  lastError: () => Error | undefined;
  close: () => Promise<void>;
}

type LogSource = Pick<InspectableQueue, 'name' | 'opts'>;

const BEGINNING_OF_STREAM = '0-0';
const CLOSE_TIMEOUT = 300;
const BLOCKING_TIMEOUT = 50;
const GIVE_UP_TIMEOUT = 1_000;

// QueueEvents has no event for an empty stream, so "no events" and "no answer yet" look the same from
// the outside. The result of the first read tells them apart.
class HistoryReader extends QueueEvents {
  private readonly history = Promise.withResolvers<true>();
  readonly historyRead = this.history.promise;

  constructor(name: string, options: QueueEventsOptions) {
    super(name, { ...options, autorun: false, blockingTimeout: BLOCKING_TIMEOUT });
  }

  protected override checkConnectionError<T>(
    read: () => Promise<T>,
    delay?: number,
  ): Promise<T | undefined> {
    return super.checkConnectionError(async () => {
      const startedAt = performance.now();
      const batch = await read();
      // BullMQ 6 also returns null when it gives up on a read that Redis never answered.
      const isAnswered = batch !== null || performance.now() - startedAt < GIVE_UP_TIMEOUT;
      // BullMQ emits a whole batch synchronously, so the next turn of the loop sees all of it.
      if (isAnswered) setImmediate(this.history.resolve, true);
      return batch;
    }, delay);
  }
}

const toTimestamp = (eventId: string): number => Number(eventId.split('-')[0]);

export const openEventLog = (queue: LogSource): EventLog => {
  const events: QueueEvent[] = [];
  let lastError: Error | undefined;
  let isClosed = false;
  const { connection, prefix } = queue.opts;
  const reader = new HistoryReader(queue.name, {
    connection: toDisposableConnection(connection, () => isClosed),
    prefix,
    lastEventId: BEGINNING_OF_STREAM,
  });

  for (const name of EVENT_NAMES) {
    reader.on(name, (payload: { jobId: string }, eventId: string) => {
      events.push({
        name,
        jobId: payload.jobId,
        timestamp: toTimestamp(eventId),
        payload: { ...payload },
      });
    });
  }
  const rememberError = (error: Error): void => {
    lastError = error;
  };
  reader.on('error', rememberError);
  reader.run().catch(rememberError);

  return {
    events: () => events,
    historyRead: reader.historyRead,
    lastError: () => lastError,
    close: async () => {
      isClosed = true;
      await settleWithin(
        reader.close().catch(() => undefined),
        CLOSE_TIMEOUT,
      );
    },
  };
};

export const readEventLog = async (
  queue: LogSource,
  timeout = DEFAULT_TIMEOUT,
): Promise<readonly QueueEvent[]> => {
  const log = openEventLog(queue);
  try {
    if (await settleWithin(log.historyRead, timeout)) return log.events();
    const cause = log.lastError();
    throw new EventHistoryError(
      `The event history of queue "${queue.name}" could not be read within ${timeout} ms${cause ? `: ${cause.message}` : ''}`,
      { cause },
    );
  } finally {
    await log.close();
  }
};
