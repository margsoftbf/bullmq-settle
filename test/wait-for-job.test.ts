import { Queue, QueueEvents } from 'bullmq';
import { Redis } from 'ioredis';
import { describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest';
import {
  JobFailedError,
  waitForJob,
  waitForJobState,
  WaitTimeoutError,
  type InspectableQueue,
} from '../src/index.js';
import { openEventLog } from '../src/internal/event-log.js';
import { connection, createGate, createQueue, idleQueue, sleep, startWorker } from './setup.js';

interface Numbers {
  a: number;
  b: number;
}

describe('waitForJob', () => {
  it('returns the typed result of a job that is still running', async () => {
    const queue = createQueue<Numbers, number>();
    startWorker(queue, async ({ data }) => {
      await sleep(50);
      return data.a + data.b;
    });
    const job = await queue.add('sum', { a: 2, b: 3 });

    const result = await waitForJob(queue, job);

    expect(result).toBe(5);
    expectTypeOf(result).toEqualTypeOf<number>();
  });

  it('returns the result of a job that finished earlier', async () => {
    const queue = createQueue<Numbers, number>();
    startWorker(queue, ({ data }) => Promise.resolve(data.a + data.b));
    const job = await queue.add('sum', { a: 1, b: 1 });
    await waitForJob(queue, job);

    expect(await waitForJob(queue, job)).toBe(2);
  });

  it('accepts the id of a job that has not been added yet', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, () => Promise.resolve('sent'));

    const [result] = await Promise.all([
      waitForJob(queue, 'welcome-1'),
      sleep(100).then(() => queue.add('send-email', {}, { jobId: 'welcome-1' })),
    ]);

    expect(result).toBe('sent');
  });

  it('returns the result of a job already removed by removeOnComplete, unlike waitUntilFinished', async () => {
    const queue = createQueue<object, string>({ defaultJobOptions: { removeOnComplete: true } });
    const worker = startWorker(queue, () => Promise.resolve('done'));
    const completed = new Promise((resolve) => worker.once('completed', resolve));
    const job = await queue.add('report', {});
    await completed;
    expect(await queue.getJob(job.id ?? '')).toBeUndefined();

    expect(await waitForJob(queue, job)).toBe('done');

    const queueEvents = new QueueEvents(queue.name, { connection });
    onTestFinished(() => queueEvents.close());
    await expect(job.waitUntilFinished(queueEvents, 2_000)).rejects.toThrow('Missing key for job');
  });

  it('rejects with the reason, attempts and stack trace of a failed job', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('send-email', {}, { attempts: 2 });

    const error: unknown = await waitForJob(queue, job).catch((reason: unknown) => reason);

    expect(error).toBeInstanceOf(JobFailedError);
    expect(error).toMatchObject({
      message: `Job ${job.id ?? ''} in queue "${queue.name}" failed after 2 attempts: SMTP down`,
      jobId: job.id,
      failedReason: 'SMTP down',
      attemptsMade: 2,
    });
    expect((error as JobFailedError).stacktrace.join('\n')).toContain('SMTP down');
  });

  it('rejects when the failed job was removed by removeOnFail', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('send-email', {}, { removeOnFail: true });

    await expect(waitForJob(queue, job)).rejects.toMatchObject({
      name: 'JobFailedError',
      failedReason: 'SMTP down',
      attemptsMade: undefined,
    });
  });

  it('waits through retries until the job succeeds', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, (job) =>
      job.attemptsMade < 2 ? Promise.reject(new Error('not yet')) : Promise.resolve('third time'),
    );
    const job = await queue.add('flaky', {}, { attempts: 3, backoff: 30 });

    expect(await waitForJob(queue, job)).toBe('third time');
  });

  it('times out with the current state of the job', async () => {
    const queue = createQueue();
    const job = await queue.add('nobody-listens', {});

    const waiting = waitForJob(queue, job, { timeout: 100 });

    await expect(waiting).rejects.toThrow(WaitTimeoutError);
    await expect(waiting).rejects.toThrow('did not finish within 100 ms: its state is "waiting"');
  });

  it('times out when the job never existed', async () => {
    const queue = createQueue();

    await expect(waitForJob(queue, 'missing', { timeout: 100 })).rejects.toThrow(
      'no such job in the queue or in its event history',
    );
  });

  it('rejects a job object from another queue, even when the ids are equal', async () => {
    const queue = createQueue();
    const job = await createQueue().add('welcome', {}, { jobId: 'same' });
    await queue.add('other', {}, { jobId: 'same' });

    await expect(waitForJob(queue, job)).rejects.toThrow('Job same belongs to queue');
  });

  it('does not return the result of a removed job with the same id', async () => {
    const queue = createQueue<{ run: number }, number>();
    startWorker(queue, async (job) => {
      await sleep(20);
      return job.data.run;
    });

    for (const run of [1, 2, 3]) {
      const job = await queue.add('sync', { run }, { jobId: 'same', removeOnComplete: true });
      expect(await waitForJob(queue, job)).toBe(run);
    }
  });

  it('rejects an empty job id', async () => {
    await expect(waitForJob(createQueue(), '')).rejects.toThrow('non-empty job id');
  });

  it('does not mix two runs when a retry finishes between its reads', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, ({ attemptsStarted }) =>
      attemptsStarted === 1 ? Promise.reject(new Error('SMTP down')) : Promise.resolve('sent'),
    );
    const job = await queue.add('welcome', {});
    await waitForJobState(queue, job, 'failed');
    const getJob = queue.getJob.bind(queue);
    vi.spyOn(queue, 'getJob').mockImplementationOnce(async (id) => {
      await job.retry();
      await waitForJobState(queue, job, 'completed');
      return getJob(id);
    });

    expect(await waitForJob(queue, job)).toBe('sent');
  });

  it('does not return an old result for a delayed job that was removed', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.resolve('sent'));
    const options = { jobId: 'same', removeOnComplete: true };
    await waitForJob(queue, await queue.add('welcome', {}, options));
    const job = await queue.add('welcome', {}, { ...options, delay: 60_000 });
    await job.remove();

    await expect(waitForJob(queue, job, { timeout: 100 })).rejects.toThrow(WaitTimeoutError);
  });

  it('does not return the failure from before a manual retry', async () => {
    const queue = createQueue();
    const worker = startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('welcome', {});
    await expect(waitForJob(queue, job)).rejects.toThrow('SMTP down');
    await worker.close();
    await job.retry();
    await job.remove();

    await expect(waitForJob(queue, job, { timeout: 100 })).rejects.toThrow(WaitTimeoutError);
  });

  it('times out when Redis is unreachable', async () => {
    const queue = new Queue('unreachable', { connection: { host: '127.0.0.1', port: 1 } });
    queue.on('error', () => undefined);
    onTestFinished(() => queue.close());

    await expect(waitForJob(queue, '1', { timeout: 200 })).rejects.toThrow('Redis did not respond');
  });

  it('works with a shared ioredis instance and a custom prefix, and leaves the connection open', async () => {
    const redis = new Redis({ host: connection.host, port: connection.port });
    onTestFinished(async () => {
      await redis.quit();
    });
    const queue = createQueue<object, string>({ connection: redis, prefix: 'custom' });
    startWorker(queue, () => Promise.resolve('ok'));
    const job = await queue.add('report', {}, { removeOnComplete: true });

    expect(await waitForJob(queue, job)).toBe('ok');
    expect(await redis.ping()).toBe('PONG');
  });

  it('checks once more at the deadline when the interval is longer than the timeout', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, () => sleep(50).then(() => 'in time'));
    const job = await queue.add('report', {});

    expect(await waitForJob(queue, job, { timeout: 400, interval: 10_000 })).toBe('in time');
  });

  it('does not open a connection when Redis answers after the timeout', async () => {
    const lateAnswer = createGate();
    const opened: string[] = [];
    const slowQueue: InspectableQueue = {
      ...idleQueue,
      get opts() {
        opened.push('log');
        return idleQueue.opts;
      },
      getJobState: () => lateAnswer.opened.then(() => 'unknown' as const),
    };

    await expect(waitForJob(slowQueue, '1', { timeout: 50 })).rejects.toThrow(WaitTimeoutError);
    opened.length = 0;
    lateAnswer.open();
    await sleep(20);

    expect(opened).toEqual([]);
  });

  it('closes the event log in bounded time when Redis goes away', async () => {
    const log = openEventLog({
      name: 'unreachable',
      opts: { connection: { host: '127.0.0.1', port: 1 } },
    });

    await expect(log.close()).resolves.toBeUndefined();
  });

  it.each([0, -1, Number.NaN])('rejects a timeout of %s', async (timeout) => {
    const queue = createQueue();

    await expect(waitForJob(queue, '1', { timeout })).rejects.toThrow(RangeError);
  });
});
