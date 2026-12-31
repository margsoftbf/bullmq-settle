import { fileURLToPath } from 'node:url';
import { describe, expect, it, onTestFinished } from 'vitest';
import {
  createTestHarness,
  processAll,
  waitForEvent,
  waitForJob,
  waitForJobState,
  WaitTimeoutError,
} from '../src/index.js';
import { connection, createQueue } from './setup.js';

// A busy machine can need a few seconds to end the process of a sandbox.
const CLOSE_TIMEOUT = 8_000;
const DOUBLE = new URL('fixtures/double.js', import.meta.url);

describe('a sandboxed processor', () => {
  it('runs in a worker of the harness', async () => {
    const harness = createTestHarness({ connection, closeTimeout: CLOSE_TIMEOUT });
    onTestFinished(() => harness.close());
    const queue = harness.createQueue<{ n: number }, number>('numbers');
    harness.startWorker(queue, DOUBLE);

    expect(await waitForJob(queue, await queue.add('double', { n: 21 }))).toBe(42);
    await expect(waitForJob(queue, await queue.add('broken', { n: 1 }))).rejects.toThrow(
      'no such number',
    );
  });

  it('works with processAll', async () => {
    const harness = createTestHarness({ connection });
    onTestFinished(() => harness.close());
    const queue = harness.createQueue<{ n: number }, number>('numbers');
    await queue.add('double', { n: 1 });
    await queue.add('double', { n: 2 });

    const { completed } = await processAll(queue, DOUBLE);

    expect(completed.map(({ returnvalue }) => returnvalue)).toEqual([2, 4]);
  });

  it('does not hold up close when it never finishes', async () => {
    const harness = createTestHarness({ connection, closeTimeout: 200 });
    const queue = harness.createQueue<{ n: number }, number>('numbers');
    harness.startWorker(queue, DOUBLE);
    const job = await queue.add('stuck', { n: 1 });
    const { payload } = await waitForEvent(queue, 'progress', { job, timeout: 10_000 });
    onTestFinished(() => {
      process.kill(Number(payload.data), 'SIGKILL');
    });

    await expect(harness.close()).rejects.toMatchObject({
      errors: [
        expect.objectContaining({ message: expect.stringContaining('never finished') as string }),
      ],
    });
  });

  it('does not count as running after it moved its job to delayed', async () => {
    const harness = createTestHarness({ connection, closeTimeout: CLOSE_TIMEOUT });
    const queue = harness.createQueue<{ n: number }, number>('numbers');
    harness.startWorker(queue, DOUBLE);
    await waitForJobState(queue, await queue.add('later', { n: 1 }), 'delayed');

    await expect(harness.close()).resolves.toBeUndefined();
  });

  it('does not hold up a timeout of processAll', async () => {
    const queue = createQueue<{ n: number }, number>();
    await queue.add('stuck', { n: 1 });
    const startedAt = performance.now();

    const [{ payload }] = await Promise.all([
      waitForEvent(queue, 'progress', { timeout: 10_000 }),
      expect(processAll(queue, DOUBLE, { timeout: 5_000 })).rejects.toThrow(WaitTimeoutError),
    ]);
    onTestFinished(() => {
      process.kill(Number(payload.data), 'SIGKILL');
    });

    expect(performance.now() - startedAt).toBeLessThan(12_000);
  });

  it.each([
    ['a URL', new URL('fixtures/missing.js', import.meta.url)],
    ['a path', '/missing/processor'],
    ['the path of a directory', fileURLToPath(new URL('fixtures', import.meta.url))],
  ])('has to exist when it is given as %s', async (_, file) => {
    const harness = createTestHarness({ connection });
    onTestFinished(() => harness.close());
    const queue = harness.createQueue('numbers');

    expect(() => harness.startWorker(queue, file)).toThrow('does not exist');
    expect(await queue.getWorkersCount()).toBe(0);
  });
});
