import type { Job } from 'bullmq';
import { readEventLog, type QueueEvent } from './internal/event-log.js';
import { resolveJobId } from './internal/job-id.js';
import type { InspectableQueue } from './types.js';

const DETAILS: Partial<Record<QueueEvent['name'], string>> = {
  added: 'name',
  progress: 'data',
  completed: 'returnvalue',
  failed: 'failedReason',
  deduplicated: 'deduplicationId',
};

const MAX_DETAILS_LENGTH = 300;

const shorten = (text: string): string =>
  text.length > MAX_DETAILS_LENGTH ? `${text.slice(0, MAX_DETAILS_LENGTH)}...` : text;

const describeDetails = ({ name, payload, timestamp }: QueueEvent): string => {
  if (name === 'delayed') return ` for ${Math.max(Number(payload.delay) - timestamp, 0)} ms`;
  const field = DETAILS[name];
  const value = field && payload[field];
  if (value === undefined || value === null) return '';
  return ` ${shorten(typeof value === 'string' ? value : JSON.stringify(value))}`;
};

export const readEvents = async (
  queue: Pick<InspectableQueue, 'name' | 'opts' | 'qualifiedName'>,
  job?: Job | string,
): Promise<QueueEvent[]> => {
  const jobId = job === undefined ? undefined : resolveJobId(queue, job);
  const events = await readEventLog(queue);
  return jobId === undefined ? [...events] : events.filter((event) => event.jobId === jobId);
};

export const formatTimeline = (events: readonly QueueEvent[]): string => {
  const start = events[0]?.timestamp ?? 0;
  const jobIds = new Set(events.map(({ jobId }) => jobId));
  const offsets = events.map(({ timestamp }) => `+${timestamp - start} ms`);
  const width = offsets.reduce((longest, { length }) => Math.max(longest, length), 0);

  return events
    .map((event, index) => {
      const label = jobIds.size > 1 ? `[${event.jobId}] ` : '';
      return `  ${(offsets[index] ?? '').padStart(width)}  ${label}${event.name}${describeDetails(event)}`;
    })
    .join('\n');
};
