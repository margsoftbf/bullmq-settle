import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { resetQueue, waitForIdle, waitForJob, waitForJobState } from '../src/index.js';
import { addFlow, createGate, createQueue, sleep, startWorker } from './setup.js';

const ALL_STATES = ['waiting', 'active', 'delayed', 'prioritized', 'completed', 'failed'] as const;

describe('resetQueue', () => {
  it('removes jobs in every state and job schedulers', async () => {
    const queue = createQueue<{ fails: boolean }>();
    const worker = startWorker(queue, ({ data }) =>
      data.fails ? Promise.reject(new Error('boom')) : Promise.resolve(),
    );
    await queue.add('completed', { fails: false });
    await queue.add('failed', { fails: true });
    await waitForIdle(queue);
    await worker.close();
    await queue.add('waiting', { fails: false });
    await queue.add('prioritized', { fails: false }, { priority: 1 });
    await queue.add('delayed', { fails: false }, { delay: 60_000 });
    await queue.upsertJobScheduler('hourly', { every: 3_600_000 });

    await resetQueue(queue);

    expect(await queue.getJobCountByTypes(...ALL_STATES)).toBe(0);
    expect(await queue.getJobSchedulers()).toEqual([]);
  });

  it('lets the running job finish, drops the rest and keeps the worker usable', async () => {
    const queue = createQueue();
    const processed: string[] = [];
    const workerErrors: Error[] = [];
    const gate = createGate();
    const worker = startWorker(queue, async (job) => {
      await gate.opened;
      processed.push(job.name);
    });
    worker.on('error', (error) => workerErrors.push(error));
    const running = await queue.add('running', {});
    await queue.add('dropped', {});
    await waitForJobState(queue, running, 'active');

    const resetting = resetQueue(queue);
    await expect.poll(() => queue.isPaused()).toBe(true);
    gate.open();
    await resetting;
    expect(processed).toEqual(['running']);

    await waitForJob(queue, await queue.add('next-test', {}));
    expect(processed).toEqual(['running', 'next-test']);
    expect(workerErrors).toEqual([]);
  });

  it('removes a parent that waits for children in another queue', async () => {
    const parents = createQueue();
    const children = createQueue();
    await addFlow(parents, children);

    await resetQueue(parents);

    expect(await parents.getJobCountByTypes('waiting-children')).toBe(0);
    expect(await children.getWaitingCount()).toBe(1);
  });

  it.each(['waiting', 'completed'])('forgets the deduplication id of a %s job', async (state) => {
    const queue = createQueue();
    const options = { deduplication: { id: 'once', ttl: 60_000 } };
    const first = await queue.add('first', {}, options);
    if (state === 'completed') {
      const worker = startWorker(queue, () => Promise.resolve());
      await waitForJob(queue, first);
      await worker.close();
    }

    await resetQueue(queue);
    await queue.add('second', {}, options);

    expect(await queue.getWaitingCount()).toBe(1);
  });

  it('lifts an active rate limit', async () => {
    const queue = createQueue<object, string>();
    await queue.rateLimit(60_000);

    await resetQueue(queue);

    expect(await queue.getRateLimitTtl()).toBeLessThanOrEqual(0);
  });

  it('resets an empty queue', async () => {
    await expect(resetQueue(createQueue())).resolves.toBeUndefined();
  });

  it.each([
    ['resumes a running queue', false],
    ['leaves a paused queue paused', true],
  ])('times out on a stuck job and %s', async (_, isPausedByUser) => {
    const queue = createQueue();
    const gate = createGate();
    startWorker(queue, () => gate.opened);
    onTestFinished(gate.open);
    await waitForJobState(queue, await queue.add('stuck', {}), 'active');
    if (isPausedByUser) await queue.pause();

    await expect(resetQueue(queue, { timeout: 100 })).rejects.toThrow(
      'could not be reset within 100 ms: 1 active',
    );
    expect(await queue.isPaused()).toBe(isPausedByUser);
  });

  it('does not touch the queue after its time is over', async () => {
    const queue = createQueue();
    const { promise: parents, resolve } = Promise.withResolvers<[]>();
    vi.spyOn(queue, 'getJobs').mockReturnValue(parents);
    const removeLimit = vi.spyOn(queue, 'removeRateLimitKey');
    await expect(resetQueue(queue, { timeout: 100 })).rejects.toThrow('within 100 ms');

    resolve([]);
    await parents;
    await sleep(20);

    expect(removeLimit).not.toHaveBeenCalled();
  });

  it('resumes the queue and keeps the original error when removing fails', async () => {
    const queue = createQueue();
    vi.spyOn(queue, 'obliterate').mockRejectedValueOnce(new Error('connection lost'));

    await expect(resetQueue(queue)).rejects.toThrow('connection lost');
    expect(await queue.isPaused()).toBe(false);
  });
});
