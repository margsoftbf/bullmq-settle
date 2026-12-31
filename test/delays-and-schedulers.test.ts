import { describe, expect, it, vi } from 'vitest';
import {
  processAll,
  expectJobScheduler,
  JobSchedulerNotFoundError,
  promoteDelayed,
  runScheduledJob,
  waitForIdle,
  waitForJob,
  waitForJobState,
} from '../src/index.js';
import { createQueue, startWorker } from './setup.js';

const HOUR = 3_600_000;

describe('skipping delays', () => {
  it('waits for a job that is delayed by a day', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, () => Promise.resolve('reminded'));
    const job = await queue.add('reminder', {}, { delay: 24 * HOUR });

    expect(await waitForJob(queue, job, { skipDelays: true })).toBe('reminded');
  });

  it('goes through long exponential backoff at once', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, (job) =>
      job.attemptsMade < 4 ? Promise.reject(new Error('down')) : Promise.resolve('up'),
    );
    const job = await queue.add(
      'sync',
      {},
      { attempts: 5, backoff: { type: 'exponential', delay: HOUR } },
    );

    expect(await waitForJob(queue, job, { skipDelays: true })).toBe('up');
  });

  it('promotes one-off jobs and leaves scheduled jobs alone', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler('hourly', { pattern: '0 0 1 1 *' }, { name: 'report' });
    await queue.add('reminder', {}, { delay: HOUR });

    expect(await promoteDelayed(queue)).toBe(1);

    expect((await queue.getWaiting()).map(({ name }) => name)).toEqual(['reminder']);
    expect(await queue.getDelayedCount()).toBe(1);
  });

  it('treats a queue with only future scheduled runs as idle', async () => {
    const queue = createQueue();
    const processed: string[] = [];
    startWorker(queue, ({ name }) => Promise.resolve(processed.push(name)));
    await queue.upsertJobScheduler('yearly', { pattern: '0 0 1 1 *' }, { name: 'report' });
    await queue.add('reminder', {}, { delay: HOUR });

    await waitForIdle(queue, { delayedJobs: 'skip' });

    expect(processed).toEqual(['reminder']);
  });
});

describe('retries of a scheduled job', () => {
  it('belong to the current run and are not left behind', async () => {
    const queue = createQueue<object, string>();
    await queue.upsertJobScheduler(
      'yearly',
      { pattern: '0 0 1 1 *' },
      { name: 'report', opts: { attempts: 2, backoff: HOUR } },
    );
    await runScheduledJob(queue, 'yearly');

    const { completed } = await processAll(queue, ({ attemptsMade }) =>
      attemptsMade === 0 ? Promise.reject(new Error('flaky')) : Promise.resolve('sent'),
    );

    expect(completed.map(({ returnvalue }) => returnvalue)).toEqual(['sent']);
  });

  it('are not mistaken for the next run', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler(
      'yearly',
      { pattern: '0 0 1 1 *' },
      { name: 'report', opts: { attempts: 2, backoff: 1_000 * 24 * HOUR } },
    );
    const worker = startWorker(queue, () => Promise.reject(new Error('down')));
    const retried = await runScheduledJob(queue, 'yearly');
    await waitForJobState(queue, retried, 'delayed');
    await worker.close();

    const next = await runScheduledJob(queue, 'yearly');

    expect(next.id).not.toBe(retried.id);
  });
});

describe('job schedulers', () => {
  it('stay registered while there is no next job', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler('digest', { every: HOUR }, { name: 'send-digest' });
    const { nextJob } = await expectJobScheduler(queue, 'digest');
    vi.spyOn(queue, 'getJobs').mockResolvedValue([]);

    expect(nextJob).toBeDefined();
    await expect(expectJobScheduler(queue, 'digest')).resolves.toMatchObject({ id: 'digest' });
    await expect(runScheduledJob(queue, 'digest')).rejects.toThrow('has no next run');
  });

  it('describes a registered scheduler and its next run', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler(
      'digest',
      { pattern: '0 8 * * *', tz: 'Europe/Warsaw' },
      { name: 'send-digest', data: { audience: 'all' } },
    );

    const run = await expectJobScheduler(queue, 'digest', {
      pattern: '0 8 * * *',
      tz: 'Europe/Warsaw',
      name: 'send-digest',
      data: { audience: 'all' },
    });

    expect(run.nextRunAt.getTime()).toBeGreaterThan(Date.now());
  });

  it('supports intervals', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler('ping', { every: HOUR });

    await expect(expectJobScheduler(queue, 'ping', { every: HOUR })).resolves.toMatchObject({
      id: 'ping',
      every: HOUR,
    });
  });

  it('runs the next scheduled job now', async () => {
    const queue = createQueue<{ audience: string }, string>();
    await queue.upsertJobScheduler(
      'digest',
      { pattern: '0 0 1 1 *' },
      { name: 'send-digest', data: { audience: 'all' } },
    );

    const job = await runScheduledJob(queue, 'digest');
    const { completed } = await processAll(queue, ({ data }) =>
      Promise.resolve(`to ${data.audience}`),
    );

    expect(completed.map(({ id, returnvalue }) => [id, returnvalue])).toEqual([[job.id, 'to all']]);
    await expect(expectJobScheduler(queue, 'digest')).resolves.toBeDefined();
  });

  it('lists the existing schedulers when the expected one is missing', async () => {
    const queue = createQueue();
    await expect(expectJobScheduler(queue, 'digest')).rejects.toThrow('there are none');
    await queue.upsertJobScheduler('digest', { pattern: '0 8 * * *' });

    const expecting = expectJobScheduler(queue, 'digest', { pattern: '0 9 * * *' });

    await expect(expecting).rejects.toThrow(JobSchedulerNotFoundError);
    await expect(expecting).rejects.toThrow('found "digest" {"pattern":"0 8 * * *"');
    await expect(runScheduledJob(queue, 'weekly')).rejects.toThrow('"weekly"');
  });
});
