import type { Job } from 'bullmq';
import { describe, expect, it } from 'vitest';
import { readEvents, simulateWorkerCrash, waitForJob, waitForJobState } from '../src/index.js';
import { createQueue, startWorker } from './setup.js';

describe('simulateWorkerCrash', () => {
  it('puts the started job back, so the next worker runs it again', async () => {
    const queue = createQueue<{ orderId: number }, string>();
    const added = await queue.add('charge', { orderId: 7 });

    const job = await simulateWorkerCrash(queue);
    expect([job.id, job.data.orderId]).toEqual([added.id, 7]);

    startWorker(queue, () => Promise.resolve('charged'));
    expect(await waitForJob(queue, job)).toBe('charged');
    const names = (await readEvents(queue, job)).map(({ name }) => name);
    expect(names.filter((name) => name === 'active')).toHaveLength(2);
    expect(names).toContain('stalled');
  });

  it('can lose the job after the processor has done its work', async () => {
    const queue = createQueue<{ orderId: number }, string>();
    const charged: number[] = [];
    const charge = ({ data }: Job<{ orderId: number }, string>) => {
      charged.push(data.orderId);
      return Promise.resolve('charged');
    };
    await queue.add('charge', { orderId: 7 });

    const job = await simulateWorkerCrash(queue, { processor: charge });
    startWorker(queue, charge);

    expect(await waitForJob(queue, job)).toBe('charged');
    expect(charged).toEqual([7, 7]);
  });

  it('gives up on a processor that never finishes', async () => {
    const queue = createQueue();
    await queue.add('charge', {}, { jobId: 'charge-7' });

    await expect(
      simulateWorkerCrash(queue, { processor: () => new Promise(() => undefined), timeout: 100 }),
    ).rejects.toThrow(
      `The processor of job charge-7 in queue "${queue.name}" did not finish within 100 ms`,
    );
  });

  it('checks its options before it runs the processor', async () => {
    const queue = createQueue();
    await queue.add('charge', {});
    let runs = 0;
    const charge = () => Promise.resolve((runs += 1));

    await expect(simulateWorkerCrash(queue, { processor: charge, interval: 0 })).rejects.toThrow(
      RangeError,
    );
    expect(runs).toBe(0);
  });

  it('passes on an error of the processor', async () => {
    const queue = createQueue();
    await queue.add('charge', {});

    await expect(
      simulateWorkerCrash(queue, { processor: () => Promise.reject(new Error('declined')) }),
    ).rejects.toThrow('declined');
  });

  it('fails a job that crashed more often than allowed', async () => {
    const queue = createQueue();
    await queue.add('charge', {});

    const job = await simulateWorkerCrash(queue, { maxStalledCount: 0 });
    startWorker(queue, () => Promise.resolve());

    const failed = await waitForJobState(queue, job, 'failed');
    expect(failed.failedReason).toContain('job stalled more than allowable limit');
  });

  it('refuses to compete with a running worker', async () => {
    const queue = createQueue();
    const worker = startWorker(queue, () => Promise.resolve());
    await worker.waitUntilReady();
    await expect.poll(() => queue.getWorkersCount()).toBe(1);

    await expect(simulateWorkerCrash(queue)).rejects.toThrow('without workers');
  });

  it('says when there is nothing to run', async () => {
    await expect(simulateWorkerCrash(createQueue())).rejects.toThrow('has no job');
  });
});
