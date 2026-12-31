import { describe, expect, it, onTestFinished } from 'vitest';
import {
  waitForIdle,
  WaitTimeoutError,
  type InspectableQueue,
  type WaitForIdleOptions,
} from '../src/index.js';
import { addFlow, createGate, createQueue, idleQueue, sleep, startWorker } from './setup.js';

describe('waitForIdle', () => {
  it('resolves at once for an empty queue', async () => {
    await expect(waitForIdle(createQueue(), { timeout: 500 })).resolves.toBeUndefined();
  });

  it('waits for every job, including jobs added by other jobs', async () => {
    const queue = createQueue<{ children: number }>();
    const processed: string[] = [];
    startWorker(queue, async (job) => {
      await sleep(20);
      for (let index = 0; index < job.data.children; index += 1) {
        await queue.add('child', { children: 0 });
      }
      processed.push(job.name);
    });
    await queue.add('parent', { children: 3 });

    await waitForIdle(queue);

    expect(processed).toEqual(['parent', 'child', 'child', 'child']);
  });

  it('waits for prioritized and delayed jobs', async () => {
    const queue = createQueue();
    const processed: string[] = [];
    startWorker(queue, (job) => Promise.resolve(processed.push(job.name)));
    await queue.add('later', {}, { delay: 150 });
    await queue.add('important', {}, { priority: 1 });

    await waitForIdle(queue);

    expect([...processed].sort()).toEqual(['important', 'later']);
  });

  it('notices a job that returns to delayed while the delayed jobs are read', async () => {
    const queue: InspectableQueue = {
      ...idleQueue,
      getJobs: () => Promise.resolve([]),
      getJobCounts: () => Promise.resolve({ active: 0, delayed: 1 }),
    };

    await expect(waitForIdle(queue, { delayedJobs: 'skip', timeout: 50 })).rejects.toThrow(
      '1 delayed',
    );
  });

  it('does not wait for delayed jobs with delayedJobs: ignore', async () => {
    const queue = createQueue();
    await queue.add('tomorrow', {}, { delay: 86_400_000 });

    await expect(waitForIdle(queue, { delayedJobs: 'ignore' })).resolves.toBeUndefined();
    await expect(waitForIdle(queue, { timeout: 100 })).rejects.toThrow('1 delayed');
  });

  it('treats a queue with only failed jobs as idle', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('boom')));
    await queue.add('broken', {});

    await waitForIdle(queue);

    expect(await queue.getFailedCount()).toBe(1);
  });

  it('times out with the number of unfinished jobs', async () => {
    const queue = createQueue();
    await queue.addBulk([
      { name: 'first', data: {} },
      { name: 'second', data: {} },
    ]);

    const waiting = waitForIdle(queue, { timeout: 100 });

    await expect(waiting).rejects.toThrow(WaitTimeoutError);
    await expect(waiting).rejects.toThrow(
      `Not idle within 100 ms: queue "${queue.name}" has 2 waiting (no worker is connected to the queue)`,
    );
  });

  it('says that the queue is paused', async () => {
    const queue = createQueue();
    await queue.pause();
    await queue.add('stuck', {});

    await expect(waitForIdle(queue, { timeout: 100 })).rejects.toThrow('(the queue is paused)');
  });

  it('rejects an unknown value of delayedJobs from untyped code', async () => {
    const options = JSON.parse('{ "delayedJobs": "promote" }') as WaitForIdleOptions;

    await expect(waitForIdle(createQueue(), options)).rejects.toThrow(
      '"delayedJobs" must be one of wait, ignore, skip, got "promote"',
    );
  });

  it('does not blame a limiter that still has room', async () => {
    const queue = createQueue();
    const gate = createGate();
    startWorker(queue, () => gate.opened, { limiter: { max: 100, duration: 60_000 } });
    onTestFinished(gate.open);
    await queue.add('running', {});
    await queue.add('next', {});

    const waiting = waitForIdle(queue, { timeout: 100 });

    await expect(waiting).rejects.toThrow('has 1 waiting, 1 active\n');
  });

  it('says how long the queue is rate limited', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.resolve(), { limiter: { max: 1, duration: 60_000 } });
    await queue.add('allowed', {});
    await queue.add('limited', {});

    await expect(waitForIdle(queue, { timeout: 100 })).rejects.toThrow(
      /\(the queue may be rate limited for another 5\d{4} ms\)/,
    );
  });

  it('waits for a chain of jobs across several queues', async () => {
    const orders = createQueue<{ round: number }>();
    const invoices = createQueue<{ round: number }>();
    const processed: string[] = [];
    startWorker(orders, async ({ data }) => {
      await sleep(20);
      await invoices.add('invoice', { round: data.round });
      processed.push(`order ${data.round}`);
    });
    startWorker(invoices, async ({ data }) => {
      await sleep(20);
      if (data.round < 3) await orders.add('order', { round: data.round + 1 });
      processed.push(`invoice ${data.round}`);
    });
    await orders.add('order', { round: 1 });

    await waitForIdle([orders, invoices]);

    expect([...processed].sort()).toEqual([
      'invoice 1',
      'invoice 2',
      'invoice 3',
      'order 1',
      'order 2',
      'order 3',
    ]);
  });

  it('names the busy queue when one of several does not become idle', async () => {
    const quiet = createQueue();
    const busy = createQueue();
    await busy.add('stuck', {});

    await expect(waitForIdle([quiet, busy], { timeout: 100 })).rejects.toThrow(
      `queue "${busy.name}" has 1 waiting`,
    );
  });

  it('rejects an empty list of queues, which would always look idle', async () => {
    await expect(waitForIdle([])).rejects.toThrow(TypeError);
  });

  it('counts prioritized jobs as unfinished', async () => {
    const queue = createQueue();
    await queue.add('important', {}, { priority: 1 });

    await expect(waitForIdle(queue, { timeout: 100 })).rejects.toThrow('1 prioritized');
  });

  it('counts a parent that waits for its children as unfinished', async () => {
    const parents = createQueue();
    const children = createQueue();
    await addFlow(parents, children);

    await expect(waitForIdle(parents, { timeout: 100 })).rejects.toThrow('1 waiting-children');
  });

  it('notices work that slips past a round of checks, in any order of queues', async () => {
    const position = { current: 2 };
    const createStage = (index: number): InspectableQueue => ({
      ...idleQueue,
      name: `stage-${index}`,
      getJobCounts: () => {
        const waiting = position.current === index ? 1 : 0;
        const isAboutToBeMissed = index === position.current - 1;
        if (isAboutToBeMissed) position.current -= 1;
        return Promise.resolve({ waiting: isAboutToBeMissed ? 0 : waiting });
      },
    });

    await expect(
      waitForIdle([createStage(0), createStage(1), createStage(2)], { timeout: 50 }),
    ).rejects.toThrow('queue "stage-0" has 1 waiting');
  });
});
