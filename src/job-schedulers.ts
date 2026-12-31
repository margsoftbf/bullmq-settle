import type { Job } from 'bullmq';
import { JobSchedulerNotFoundError } from './errors.js';
import { describeExpected, listJobs } from './internal/find-jobs.js';
import { matchesPartial } from './internal/matches-partial.js';
import { isFutureRun, promoteIfDelayed } from './promote-delayed.js';
import type { InspectableQueue } from './types.js';

export interface JobSchedulerMatch {
  every?: number;
  pattern?: string;
  tz?: string;
  name?: string;
  data?: unknown;
}

export interface RegisteredScheduler<J extends Job = Job> extends JobSchedulerMatch {
  id: string;
  nextRunAt: Date;
  nextJob: J | undefined;
}

interface SchedulerRecord {
  key: string;
  name: string;
  every?: unknown;
  pattern?: unknown;
  tz?: unknown;
  next?: unknown;
  template?: { data?: unknown };
}

interface SchedulerQueue<J extends Job = Job> extends Pick<
  InspectableQueue<J>,
  'name' | 'getJobs'
> {
  getJobSchedulers(): Promise<SchedulerRecord[]>;
}

// BullMQ 5 returns strings and nulls here, although its types promise numbers and undefined.
const toNumber = (value: unknown): number | undefined => (value ? Number(value) : undefined);
const toText = (value: unknown): string | undefined =>
  typeof value === 'string' && value ? value : undefined;

const listSchedulers = async <J extends Job>(
  queue: SchedulerQueue<J>,
): Promise<RegisteredScheduler<J>[]> => {
  const records = await queue.getJobSchedulers();
  const jobs = await listJobs(queue, ['delayed', 'waiting', 'prioritized']);
  const nextJobs = new Map(jobs.filter(isFutureRun).map((job) => [job.repeatJobKey, job]));

  return records.map(({ key, name, every, pattern, tz, next, template }) => {
    const nextJob = nextJobs.get(key);
    return {
      id: key,
      every: toNumber(every),
      pattern: toText(pattern),
      tz: toText(tz),
      name: nextJob?.name ?? name,
      data: nextJob ? (nextJob.data as unknown) : template?.data,
      nextRunAt: new Date(Number(next)),
      nextJob,
    };
  });
};

const describeScheduler = ({ id, every, pattern, tz, name, data }: RegisteredScheduler): string =>
  `"${id}" ${JSON.stringify({ every, pattern, tz, name, data })}`;

export const expectJobScheduler = async <J extends Job>(
  queue: SchedulerQueue<J>,
  schedulerId: string,
  expected: JobSchedulerMatch = {},
): Promise<RegisteredScheduler<J>> => {
  const schedulers = await listSchedulers(queue);
  const scheduler = schedulers.find(({ id }) => id === schedulerId);
  if (scheduler && matchesPartial(scheduler, expected)) return scheduler;

  const found =
    schedulers.length > 0
      ? `found ${schedulers.map(describeScheduler).join(', ')}`
      : 'there are none';
  throw new JobSchedulerNotFoundError(
    `Expected job scheduler "${schedulerId}" ${describeExpected(expected)} in queue "${queue.name}", but ${found}`,
  );
};

export const runScheduledJob = async <J extends Job>(
  queue: SchedulerQueue<J>,
  schedulerId: string,
): Promise<J> => {
  const { nextJob } = await expectJobScheduler(queue, schedulerId);
  if (!nextJob) {
    throw new Error(
      `Job scheduler "${schedulerId}" in queue "${queue.name}" has no next run. It reached its limit, or a worker is starting the job right now.`,
    );
  }
  await promoteIfDelayed(nextJob);
  return nextJob;
};
