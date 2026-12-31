import type { Job } from 'bullmq';
import { describe, expect, it } from 'vitest';
import { processAll, WaitTimeoutError } from '../src/index.js';
import { createGate, createQueue } from './setup.js';

describe('processAll', () => {
  it('processes everything, including retries, and splits the results', async () => {
    const queue = createQueue<{ fails: boolean }, string>();
    await queue.add('good', { fails: false });
    await queue.add('bad', { fails: true }, { attempts: 3, backoff: 60_000 });

    const { completed, failed } = await processAll(queue, ({ name, data }) =>
      data.fails ? Promise.reject(new Error('no')) : Promise.resolve(`${name} done`),
    );

    expect(completed.map(({ returnvalue }) => returnvalue)).toEqual(['good done']);
    expect(failed.map(({ name, attemptsMade }) => [name, attemptsMade])).toEqual([['bad', 3]]);
  });

  it('processes jobs added by the processor', async () => {
    const queue = createQueue<{ depth: number }, number>();
    await queue.add('node', { depth: 3 });

    const { completed } = await processAll(queue, async ({ data }) => {
      if (data.depth > 0) await queue.add('node', { depth: data.depth - 1 });
      return data.depth;
    });

    expect(completed.map(({ returnvalue }) => returnvalue)).toEqual([3, 2, 1, 0]);
  });

  it('returns at once for an empty queue and leaves no worker behind', async () => {
    const queue = createQueue();

    expect(await processAll(queue, () => Promise.resolve())).toEqual({ completed: [], failed: [] });

    await expect.poll(() => queue.getWorkersCount()).toBe(0);
  });

  it('runs jobs side by side with a higher concurrency', async () => {
    const queue = createQueue();
    const gates = { first: createGate(), second: createGate() };
    await queue.add('first', {});
    await queue.add('second', {});
    const meetTheOther = async ({ name }: Job) => {
      const [own, other] =
        name === 'first' ? [gates.first, gates.second] : [gates.second, gates.first];
      own.open();
      await other.opened;
    };

    const { completed } = await processAll(queue, meetTheOther, { concurrency: 2 });

    expect(completed).toHaveLength(2);
  });

  it('can leave delayed jobs alone', async () => {
    const queue = createQueue();
    await queue.add('later', {}, { delay: 60_000 });

    const { completed } = await processAll(queue, () => Promise.resolve(), {
      delayedJobs: 'ignore',
    });

    expect(completed).toEqual([]);
    expect(await queue.getDelayedCount()).toBe(1);
  });

  it('times out on a stuck processor without hanging', async () => {
    const queue = createQueue();
    const gate = createGate();
    await queue.add('stuck', {});

    await expect(processAll(queue, () => gate.opened, { timeout: 100 })).rejects.toThrow(
      WaitTimeoutError,
    );
    gate.open();
  });
});
