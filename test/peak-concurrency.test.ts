import { beforeAll, describe, expect, it } from 'vitest';
import { waitForIdle } from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { createGate, createQueue, sleep, startWorker } from './setup.js';

beforeAll(() => {
  expect.extend(queueMatchers);
});

const takeTime = (): Promise<void> => sleep(20);

describe('toHavePeakConcurrency', () => {
  it('counts jobs that ran at the same time in different workers', async () => {
    const queue = createQueue();
    const gate = createGate();
    let started = 0;
    const meetTheOther = async (): Promise<void> => {
      started += 1;
      if (started === 2) gate.open();
      await gate.opened;
    };
    startWorker(queue, meetTheOther);
    startWorker(queue, meetTheOther);
    await queue.addBulk([
      { name: 'sync', data: {} },
      { name: 'sync', data: {} },
      { name: 'sync', data: {} },
    ]);
    await waitForIdle(queue);

    await expect(queue).toHavePeakConcurrency(2);
    await expect(queue).not.toHavePeakConcurrency(1);
  });

  it('confirms a global limit across workers', async () => {
    const queue = createQueue();
    await queue.setGlobalConcurrency(1);
    startWorker(queue, takeTime);
    startWorker(queue, takeTime);
    await queue.addBulk(Array.from({ length: 6 }, () => ({ name: 'sync', data: {} })));
    await waitForIdle(queue);

    await expect(queue).toHavePeakConcurrency(1);
  });

  it('does not count a job twice when it is retried', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('down')));
    await queue.add('now', {}, { attempts: 3 });
    await queue.add('later', {}, { attempts: 2, backoff: 10 });
    await queue.add('important', {}, { attempts: 2, priority: 1 });
    await waitForIdle(queue);

    await expect(queue).toHavePeakConcurrency(1);
  });

  it('is zero before any job has started and names the jobs otherwise', async () => {
    const queue = createQueue();
    await queue.add('sync', {}, { jobId: 'first' });
    await expect(queue).toHavePeakConcurrency(0);

    startWorker(queue, takeTime);
    await waitForIdle(queue);

    await expect(expect(queue).toHavePeakConcurrency(2)).rejects.toThrow(
      `Expected queue "${queue.name}" to have a peak concurrency of 2, but it was 1 (jobs first)`,
    );
  });
});
