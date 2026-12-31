import { randomUUID } from 'node:crypto';
import { Queue, UnrecoverableError, type Job } from 'bullmq';
import { Redis } from 'ioredis';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import {
  createTestHarness,
  expectJobAdded,
  resetQueue,
  waitForJob,
  waitForJobState,
  WaitTimeoutError,
  type TestHarnessOptions,
} from '../src/index.js';
import { addFlow, connection, createGate, sleep } from './setup.js';

const createHarness = (options: Partial<TestHarnessOptions> = {}) => {
  const harness = createTestHarness({ connection, ...options });
  onTestFinished(() => harness.close());
  return harness;
};

const countKeys = async (prefix: string): Promise<number> => {
  const redis = new Redis(connection);
  const keys = await redis.keys(`${prefix}*`);
  await redis.quit();
  return keys.length;
};

describe('createTestHarness', () => {
  it('isolates queues with the same name in parallel harnesses', async () => {
    const first = createHarness().createQueue('emails');
    const second = createHarness().createQueue('emails');
    await first.add('welcome', {});

    expect(await first.getWaitingCount()).toBe(1);
    expect(await second.getWaitingCount()).toBe(0);
  });

  it('runs typed workers and flows on its own prefix', async () => {
    const harness = createHarness();
    const queue = harness.createQueue<{ n: number }, number>('math');
    harness.startWorker(queue, ({ data }) => Promise.resolve(data.n * 2));
    const flow = await harness
      .createFlowProducer()
      .add({ name: 'double', queueName: 'math', data: { n: 21 } });

    expect(await waitForJob(queue, flow.job)).toBe(42);
  });

  it('gives application code its prefix', async () => {
    const harness = createHarness({ prefix: `my-app-${randomUUID()}` });
    const queue = harness.createQueue('emails');
    const applicationQueue = new Queue('emails', { connection, prefix: harness.prefix });
    onTestFinished(() => applicationQueue.close());
    await applicationQueue.add('welcome', {});

    await expect(expectJobAdded(queue, 'welcome')).resolves.toBeDefined();
  });

  it('removes its data and is safe to close twice', async () => {
    const harness = createHarness();
    const queue = harness.createQueue('emails');
    harness.startWorker(queue, () => Promise.resolve());
    await waitForJob(queue, await queue.add('welcome', {}));
    await queue.add('later', {}, { delay: 60_000 });
    expect(await countKeys(harness.prefix)).toBeGreaterThan(0);

    await harness.close();
    await harness.close();

    expect(await countKeys(harness.prefix)).toBe(0);
  });

  it('closes itself at the end of an await using block', async () => {
    let prefix: string;
    {
      await using harness = createTestHarness({ connection });
      prefix = harness.prefix;
      await harness.createQueue('emails').add('welcome', {});
    }

    expect(await countKeys(prefix)).toBe(0);
  });

  it('removes a rate limit and parents that wait for children', async () => {
    const harness = createHarness();
    const parents = harness.createQueue('orders');
    const children = harness.createQueue('payments');
    await addFlow(parents, children);
    await parents.rateLimit(60_000);

    await harness.close();

    expect(await countKeys(harness.prefix)).toBe(0);
  });

  it('works with a shared ioredis client and leaves it open', async () => {
    const redis = new Redis({ host: connection.host, port: connection.port });
    onTestFinished(() => {
      redis.disconnect();
    });
    const harness = createHarness({ connection: redis });
    const queue = harness.createQueue<object, string>('emails');
    harness.startWorker(queue, () => Promise.resolve('sent'));

    expect(await waitForJob(queue, await queue.add('welcome', {}))).toBe('sent');
    await harness.close();

    expect(await redis.ping()).toBe('PONG');
  });

  it('collects the errors of its workers', () => {
    const harness = createHarness();
    const worker = harness.startWorker(harness.createQueue('emails'), () => Promise.resolve());
    const error = new Error('could not renew lock');

    worker.emit('error', error);

    expect(harness.workerErrors).toEqual([error]);
  });

  it('refuses to create anything after it was closed', async () => {
    const harness = createHarness();
    const queue = harness.createQueue('emails');
    await harness.close();

    expect(() => harness.createQueue('late')).toThrow('The test harness is closed');
    expect(() => harness.startWorker(queue, () => Promise.resolve())).toThrow('is closed');
    expect(() => harness.createFlowProducer()).toThrow('is closed');
    await expect(harness.runJob(() => Promise.resolve(), { data: {} })).rejects.toThrow(
      'is closed',
    );
  });

  it('closes a worker that the test has closed already', async () => {
    const harness = createHarness();
    const worker = harness.startWorker(harness.createQueue('emails'), () => Promise.resolve());
    await worker.close();

    await expect(harness.close()).resolves.toBeUndefined();
  });

  it('rejects worker options that BullMQ would refuse after connecting', () => {
    const harness = createHarness();
    const queue = harness.createQueue('emails');
    const start = (options: object) => harness.startWorker(queue, () => Promise.resolve(), options);

    expect(() => start({ concurrency: 0 })).toThrow('"concurrency" must be at least 1, got 0');
    expect(() => start({ maxStalledCount: -1 })).toThrow('"maxStalledCount" must be 0 or more');
    expect(() => start({ drainDelay: 0 })).toThrow('"drainDelay" must be more than 0, got 0');
  });

  it('treats worker options that are undefined as missing', async () => {
    const queue = createHarness().createQueue('emails');
    const harness = createHarness();
    harness.startWorker(queue, () => Promise.resolve('sent'), {
      concurrency: undefined,
      drainDelay: undefined,
    });

    expect(await waitForJob(queue, await queue.add('welcome', {}))).toBe('sent');
    await expect(harness.close()).resolves.toBeUndefined();
  });

  it('shows the error of its worker when a job never finishes', async () => {
    const harness = createHarness();
    const queue = harness.createQueue('emails');
    harness.startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('welcome', {}, { attempts: 2, backoff: { type: 'exponentail' } });

    await expect(waitForJob(queue, job, { timeout: 300 })).rejects.toThrow(
      /its state is "active" \(the last worker error in this queue: .*exponentail/,
    );
  });

  it('forgets the error of its worker after a reset', async () => {
    const harness = createHarness({ closeTimeout: 200 });
    const queue = harness.createQueue('emails');
    const worker = harness.startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    await queue.add('welcome', {}, { attempts: 2, backoff: { type: 'exponentail' } });
    await expect.poll(() => harness.workerErrors.length).toBeGreaterThan(0);
    await worker.close();
    await queue.obliterate({ force: true });
    await resetQueue(queue);
    const gate = createGate();
    harness.startWorker(queue, () => gate.opened);

    const waiting = waitForJob(queue, await queue.add('welcome', {}), { timeout: 200 });

    await expect(waiting).rejects.toThrow('its state is "active"\nTimeline');
    gate.open();
  });

  it('rejects a key prefix of the connection', () => {
    expect(() => createTestHarness({ connection: { ...connection, keyPrefix: 'app:' } })).toThrow(
      'use "prefix" instead',
    );
  });

  it('closes with two objects of the same queue', async () => {
    const harness = createTestHarness({ connection });
    const queues = [harness.createQueue('emails'), harness.createQueue('emails')];
    await queues[0]?.add('welcome', {});

    await expect(harness.close()).resolves.toBeUndefined();
    expect(queues.map(({ closing }) => closing)).not.toContain(undefined);
    expect(await countKeys(harness.prefix)).toBe(0);
  });

  it('keeps every progress of an object that the processor changes', async () => {
    const { progress } = await createHarness().runJob(
      async (job) => {
        const state = { done: 0 };
        await job.updateProgress(state);
        state.done = 1;
        await job.updateProgress(state);
      },
      { data: {} },
    );

    expect(progress).toEqual([{ done: 0 }, { done: 1 }]);
  });

  it('closes within the hook limit of Jest when Redis is down', async () => {
    const harness = createTestHarness({ connection: { host: '127.0.0.1', port: 1 } });
    const queue = harness.createQueue('emails');
    queue.on('error', () => undefined);
    harness.startWorker(queue, () => Promise.resolve());
    const startedAt = performance.now();

    await expect(harness.close()).rejects.toThrow('Redis does not respond');

    expect(performance.now() - startedAt).toBeLessThan(5_000);
  });

  it('closes a worker that waits for its rate limit', async () => {
    const harness = createHarness({ closeTimeout: 1_000 });
    const queue = harness.createQueue('emails');
    harness.startWorker(queue, () => Promise.resolve(), { limiter: { max: 1, duration: 60_000 } });
    const first = await queue.add('first', {});
    await queue.add('second', {});
    await waitForJob(queue, first);
    await expect.poll(() => queue.getRateLimitTtl()).toBeGreaterThan(0);
    await sleep(50);

    await expect(harness.close()).resolves.toBeUndefined();
  });

  it('does not hang on a stuck job of a paused worker', async () => {
    const gate = createGate();
    const harness = createTestHarness({ connection, closeTimeout: 100 });
    const queue = harness.createQueue('emails');
    const worker = harness.startWorker(queue, () => gate.opened);
    await waitForJobState(queue, await queue.add('stuck', {}), 'active');
    await worker.pause(true);

    await expect(harness.close()).rejects.toThrow(AggregateError);
    gate.open();
    await worker.close();
  });

  it('rejects a close timeout that is not a duration', () => {
    expect(() => createTestHarness({ connection, closeTimeout: Number.NaN })).toThrow(
      '"closeTimeout" must be a positive number',
    );
  });

  it('stops a worker whose processor never finishes and reports it', async () => {
    const harness = createTestHarness({ connection, closeTimeout: 100 });
    const queue = harness.createQueue('emails');
    const worker = harness.startWorker(queue, () => createGate().opened);
    await waitForJobState(queue, await queue.add('stuck', {}), 'active');

    const error: unknown = await harness.close().catch((reason: unknown) => reason);

    expect(error).toBeInstanceOf(AggregateError);
    expect(String((error as AggregateError).errors)).toContain('Its processor never finished');
    await expect(worker.close()).resolves.toBeUndefined();
  });
});

describe('runJob', () => {
  it('runs a processor with a real job and returns everything it produced', async () => {
    const run = await createHarness().runJob<{ to: string }, string>(
      async (job) => {
        await job.log('rendering');
        await job.updateProgress(50);
        await job.updateProgress({ step: 'sending' });
        return `sent to ${job.data.to}`;
      },
      { name: 'welcome', data: { to: 'ada@example.com' } },
    );

    expect(run.result).toBe('sent to ada@example.com');
    expect(run.logs).toEqual(['rendering']);
    expect(run.progress).toEqual([50, { step: 'sending' }]);
    expect(run.job.name).toBe('welcome');
    expect(run.job.finishedOn).toBeTypeOf('number');
  });

  it('rejects with the original error of the processor', async () => {
    class SmtpError extends Error {}
    const error = new SmtpError('refused');

    await expect(createHarness().runJob(() => Promise.reject(error), { data: {} })).rejects.toBe(
      error,
    );
  });

  it('stops the worker when the job does not finish in time', async () => {
    let calls = 0;
    const running = createHarness().runJob(
      () => {
        calls += 1;
        return Promise.reject(new Error('SMTP down'));
      },
      { data: {}, opts: { attempts: 2, backoff: 400 }, timeout: 200 },
    );

    await expect(running).rejects.toThrow(WaitTimeoutError);
    await sleep(400);
    expect(calls).toBe(1);
  });

  it('skips the backoff on request', async () => {
    const run = await createHarness().runJob(
      ({ attemptsMade }) =>
        attemptsMade === 0 ? Promise.reject(new Error('flaky')) : Promise.resolve('ok'),
      { data: {}, opts: { attempts: 2, backoff: 3_600_000 }, skipDelays: true },
    );

    expect(run.result).toBe('ok');
  });

  it('keeps the logs of a job that asks to be removed', async () => {
    const run = await createHarness().runJob((job) => job.log('sent'), {
      data: {},
      opts: { removeOnComplete: true },
    });

    expect(run.logs).toEqual(['sent']);
  });

  it('returns the value itself, not its JSON form', async () => {
    const run = await createHarness().runJob(() => Promise.resolve(new Date(0)), { data: {} });

    expect(run.result.getTime()).toBe(0);
  });

  it('keeps the number of parameters, which decides about the abort signal', async () => {
    const readSignal = (_job: Job, _token?: string, signal?: AbortSignal) =>
      Promise.resolve(typeof signal);
    const harness = createHarness();
    const queue = harness.createQueue<object, string>('signals');
    harness.startWorker(queue, readSignal);
    const expected = await waitForJob(queue, await queue.add('direct', {}));

    const { result } = await harness.runJob(readSignal, { data: {} });

    expect(result).toBe(expected);
  });

  it('keeps falsy results', async () => {
    const run = await createHarness().runJob(() => Promise.resolve(0), { data: {} });

    expect([run.result, run.job.returnvalue]).toEqual([0, 0]);
  });

  it('honours attempts and stops at an unrecoverable error', async () => {
    const harness = createHarness();
    let attempts = 0;
    const flaky = () => {
      attempts += 1;
      return attempts < 3 ? Promise.reject(new Error('flaky')) : Promise.resolve('ok');
    };

    const { result, job } = await harness.runJob(flaky, { data: {}, opts: { attempts: 3 } });
    expect([result, job.attemptsMade]).toEqual(['ok', 3]);

    const reject = vi.fn(() => Promise.reject(new UnrecoverableError('bad input')));
    await expect(harness.runJob(reject, { data: {}, opts: { attempts: 5 } })).rejects.toThrow(
      'bad input',
    );
    expect(reject).toHaveBeenCalledTimes(1);
  });
});
