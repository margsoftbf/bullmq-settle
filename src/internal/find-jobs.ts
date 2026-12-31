import type { Job, JobType } from 'bullmq';
import { isAsymmetricMatcher, matchesPartial } from './matches-partial.js';
import type { InspectableQueue } from '../types.js';

export interface JobMatch {
  data?: unknown;
  opts?: unknown;
}

const ALL_STATES: JobType[] = [
  'waiting',
  'prioritized',
  'active',
  'delayed',
  'waiting-children',
  'completed',
  'failed',
];

const MAX_LISTED_JOBS = 5;

export const listJobs = async <J extends Job>(
  queue: Pick<InspectableQueue<J>, 'getJobs'>,
  states: JobType[] = ALL_STATES,
): Promise<J[]> => {
  const jobs = await queue.getJobs(states);
  return jobs.filter((job) => job !== undefined);
};

// BullMQ stores a numeric backoff as an object.
const toStoredOptions = (opts: unknown): unknown => {
  if (typeof opts !== 'object' || opts === null || !('backoff' in opts)) return opts;
  const { backoff } = opts;
  return typeof backoff === 'number' && Number.isFinite(backoff)
    ? { ...opts, backoff: { type: 'fixed', delay: backoff } }
    : opts;
};

export const filterJobs = <J extends Job>(jobs: J[], name: string, { data, opts }: JobMatch): J[] =>
  jobs.filter(
    (job) =>
      job.name === name &&
      matchesPartial(job.data, data) &&
      matchesPartial(job.opts, toStoredOptions(opts)),
  );

const describeValue = (_key: string, value: unknown): unknown => {
  if (value === undefined) return '(undefined)';
  return isAsymmetricMatcher(value) ? (value.toAsymmetricMatcher?.() ?? 'custom matcher') : value;
};

// JSON.stringify alone would drop undefined and the contents of matchers such as expect.any(String).
export const describeExpected = (expected: unknown): string =>
  JSON.stringify(expected, describeValue);

export const describeExpectation = (name: string, { data, opts }: JobMatch): string => {
  const details = [
    data === undefined ? '' : `data ${describeExpected(data)}`,
    opts === undefined ? '' : `options ${describeExpected(opts)}`,
  ].filter(Boolean);
  return [`job "${name}"`, details.join(' and ')].filter(Boolean).join(' with ');
};

export const describeJobs = (jobs: Job[], { opts }: JobMatch): string => {
  if (jobs.length === 0) return 'the queue has no jobs';
  const describeOptions = (job: Job): string =>
    opts === undefined ? '' : ` with options ${JSON.stringify(job.opts)}`;
  const listed = jobs
    .slice(0, MAX_LISTED_JOBS)
    .map((job) => `"${job.name}" ${JSON.stringify(job.data)}${describeOptions(job)}`);
  const hiddenCount = jobs.length - listed.length;
  return `found ${listed.join(', ')}${hiddenCount > 0 ? ` and ${hiddenCount} more` : ''}`;
};
