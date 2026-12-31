import {
  DelayedError,
  UnrecoverableError,
  WaitingChildrenError,
  Worker,
  type Job,
  type Queue,
} from 'bullmq';
import { beforeAll, describe, expect, it, onTestFinished } from 'vitest';
import {
  createTestHarness,
  processAll,
  expectJobAdded,
  readEvents,
  waitForEvent,
  waitForFlow,
  waitForJob,
  waitForJobState,
  type TestHarness,
} from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { connection, createGate } from './setup.js';

beforeAll(() => {
  expect.extend(queueMatchers);
});

// BullMQ 5.30 can neither cancel a job nor replace a deduplicated one.
const isLateRelease = 'cancelJob' in Worker.prototype;

const isCancellable = (worker: object): worker is { cancelJob: (id: string) => boolean } =>
  'cancelJob' in worker;

const startHarness = () => {
  const harness = createTestHarness({ connection });
  onTestFinished(() => harness.close());
  return harness;
};

describe('recipes from the documentation', () => {
  it('a job that works in steps', async () => {
    interface Import {
      step: 'request' | 'download';
    }
    const importReport = async (job: Job<Import, string>, token?: string): Promise<string> => {
      if (job.data.step === 'download') return 'imported';
      await job.updateData({ step: 'download' });
      await job.moveToDelayed(Date.now() + 3_600_000, token);
      throw new DelayedError();
    };

    const { result, job } = await startHarness().runJob(importReport, {
      data: { step: 'request' },
      skipDelays: true,
    });

    expect(result).toBe('imported');
    expect(job.data.step).toBe('download');
  });

  it('a shutdown in the middle of a job', async () => {
    const harness = startHarness();
    const queue = harness.createQueue<object, string>('reports');
    const gate = createGate();
    const worker = harness.startWorker(queue, () => gate.opened.then(() => 'saved'));
    const running = await queue.add('first', {});
    const waiting = await queue.add('second', {});
    await waitForJobState(queue, running, 'active');

    const closing = worker.close();
    gate.open();
    await closing;

    await expect(queue).toHaveCompletedJob(running, 'saved');
    expect(await queue.getJobState(waiting.id ?? '')).toBe('waiting');
  });

  it('a processor that hits the limit of an external API', async () => {
    const harness = startHarness();
    const queue = harness.createQueue<object, string>('sync');
    let calls = 0;
    harness.startWorker(
      queue,
      async () => {
        calls += 1;
        if (calls > 1) return 'synced';
        await queue.rateLimit(100);
        throw Worker.RateLimitError();
      },
      { limiter: { max: 10, duration: 1_000 } },
    );
    const job = await queue.add('sync', {});

    expect(await waitForJob(queue, job)).toBe('synced');
    await expect(queue).toHaveStartedJob(job, 2);
  });

  it('a failed job that is retried by hand', async () => {
    const harness = startHarness();
    const queue = harness.createQueue<object, string>('payments');
    let isDown = true;
    harness.startWorker(queue, () =>
      isDown ? Promise.reject(new Error('gateway down')) : Promise.resolve('paid'),
    );
    const job = await queue.add('charge', {});
    const failed = await waitForJobState(queue, job, 'failed');

    isDown = false;
    await failed.retry();

    expect(await waitForJob(queue, job)).toBe('paid');
  });

  it('a flow added somewhere inside the application', async () => {
    const harness = startHarness();
    const orders = harness.createQueue<object, string>('orders');
    const payments = harness.createQueue<object, string>('payments');
    const flows = harness.createFlowProducer();
    const placeOrder = async (): Promise<void> => {
      await flows.add({
        name: 'order',
        queueName: 'orders',
        children: [{ name: 'charge', queueName: 'payments' }],
      });
    };
    await placeOrder();

    const root = await expectJobAdded(orders, 'order');
    const flow = await flows.getFlow({
      id: root.id ?? '',
      queueName: 'orders',
      prefix: harness.prefix,
    });
    harness.startWorker(orders, () => Promise.resolve('shipped'));
    harness.startWorker(payments, () => Promise.resolve('paid'));
    const result = await waitForFlow([orders, payments], flow);

    expect(result.returnvalue).toBe('shipped');
    expect(result.children.map(({ name, returnvalue }) => [name, returnvalue])).toEqual([
      ['charge', 'paid'],
    ]);
  });

  it('every pause of an exponential backoff', async () => {
    const harness = startHarness();
    const queue = harness.createQueue('emails');
    harness.startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add(
      'welcome',
      {},
      { attempts: 3, backoff: { type: 'exponential', delay: 60_000 } },
    );
    await expect(waitForJob(queue, job, { skipDelays: true })).rejects.toThrow('after 3 attempts');

    const events = await readEvents(queue, job);
    const pauses = events
      .filter(({ name }) => name === 'delayed')
      .map(({ payload, timestamp }) => Math.round((Number(payload.delay) - timestamp) / 1_000));

    expect(pauses).toEqual([60, 120]);
  });

  it('a deduplication that has expired', async () => {
    const queue = startHarness().createQueue('imports');
    const requestImport = () =>
      queue.add('import', {}, { deduplication: { id: 'customer-1', ttl: 60_000 } });
    await requestImport();
    await requestImport();
    await expect(queue).toHaveJobCount(1, 'waiting');

    await queue.removeDeduplicationKey('customer-1');
    await requestImport();

    await expect(queue).toHaveJobCount(2, 'waiting');
  });

  it.runIf(isLateRelease)('a debounced job', async () => {
    const queue = startHarness().createQueue<{ version: number }, number>('search-index');
    const deduplication = { id: 'product-7', ttl: 60_000, extend: true, replace: true };
    const requestIndexing = (version: number) =>
      queue.add('index', { version }, { delay: 60_000, deduplication });
    await requestIndexing(1);
    await requestIndexing(2);
    await requestIndexing(3);

    const { completed } = await processAll(queue, (job) => Promise.resolve(job.data.version), {
      delayedJobs: 'skip',
    });

    expect(completed.map(({ returnvalue }) => returnvalue)).toEqual([3]);
  });

  it('a job that adds its own children', async () => {
    const harness = startHarness();
    const orders = harness.createQueue<{ isSplit?: boolean }, string>('orders');
    const parcels = harness.createQueue<object, string>('parcels');
    harness.startWorker(parcels, () => Promise.resolve('packed'));
    harness.startWorker(orders, async (job, token = '') => {
      if (!job.data.isSplit) {
        const parent = { id: job.id ?? '', queue: job.queueQualifiedName };
        await parcels.add('parcel', {}, { parent });
        await parcels.add('parcel', {}, { parent });
        await job.updateData({ isSplit: true });
        if (await job.moveToWaitingChildren(token)) throw new WaitingChildrenError();
      }
      return Object.values(await job.getChildrenValues<string>()).join(', ');
    });

    const job = await orders.add('order', {});

    expect(await waitForJob(orders, job)).toBe('packed, packed');
    await expect(parcels).toHaveJobCount(2, 'completed');
  });

  it('a second job with the same id', async () => {
    const queue = startHarness().createQueue('invoices');
    await queue.add('invoice', { version: 1 }, { jobId: 'invoice-7' });

    await queue.add('invoice', { version: 2 }, { jobId: 'invoice-7' });

    await waitForEvent(queue, 'duplicated', { job: 'invoice-7' });
    await expect(queue).toHaveJobCount(1, 'waiting');
    await expect(queue).toHaveJob('invoice', { version: 1 });
  });

  it.runIf(isLateRelease)('a job that is cancelled while it runs', async () => {
    const harness = startHarness();
    const queue = harness.createQueue('exports');
    const exportUntilCancelled = (_job: Job, _token?: string, signal?: AbortSignal) =>
      new Promise((_, reject) => {
        signal?.addEventListener('abort', () => {
          reject(new UnrecoverableError('cancelled by the user'));
        });
      });
    const worker = harness.startWorker(queue, exportUntilCancelled);
    const job = await queue.add('export', {}, { attempts: 3 });

    await expect.poll(() => isCancellable(worker) && worker.cancelJob(job.id ?? '')).toBe(true);

    await expect(queue).toHaveFailedJob(job, 'cancelled by the user');
    await expect(queue).toHaveStartedJob(job, 1);
  });
});

const itWithQueue = it.extend<{ harness: TestHarness; emails: Queue }>({
  // Vitest requires the destructuring to find out which fixtures are needed.
  // eslint-disable-next-line no-empty-pattern
  harness: async ({}, use) => {
    await using harness = createTestHarness({ connection });
    await use(harness);
  },
  emails: async ({ harness }, use) => {
    await use(harness.createQueue('emails'));
  },
});

describe('a queue as a Vitest fixture', () => {
  itWithQueue('starts empty', async ({ emails }) => {
    await emails.add('welcome', {});
    await expect(emails).toHaveJobCount(1, 'waiting');
  });

  itWithQueue('is not shared with other tests', async ({ emails }) => {
    await expect(emails).toHaveJobCount(0, 'waiting');
  });
});
