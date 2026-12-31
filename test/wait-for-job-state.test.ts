import { describe, expect, it } from 'vitest';
import { JobFailedError, waitForJobState, WaitTimeoutError } from '../src/index.js';
import { createGate, createQueue, sleep, startWorker } from './setup.js';

describe('waitForJobState', () => {
  it('resolves with the job once a worker picks it up', async () => {
    const queue = createQueue<{ id: number }>();
    startWorker(queue, () => sleep(300));
    const added = await queue.add('slow', { id: 7 });

    const job = await waitForJobState(queue, added, 'active');

    expect(job.data).toEqual({ id: 7 });
  });

  it('sees a failed attempt waiting for its retry', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('try again')));
    const added = await queue.add('flaky', {}, { attempts: 2, backoff: 60_000 });

    const job = await waitForJobState(queue, added, 'delayed');

    expect(job.attemptsMade).toBe(1);
    expect(job.failedReason).toBe('try again');
  });

  it('accepts several states and a job id', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('no')));
    await queue.add('any', {}, { jobId: 'any-1' });

    const job = await waitForJobState(queue, 'any-1', ['completed', 'failed']);

    expect(await job.isFailed()).toBe(true);
  });

  it('rejects at once when the job has failed for good', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('card declined')));
    const job = await queue.add('charge', {}, { attempts: 2 });

    const waiting = waitForJobState(queue, job, ['delayed', 'completed']);

    await expect(waiting).rejects.toThrow(JobFailedError);
    await expect(waiting).rejects.toMatchObject({
      jobId: job.id,
      failedReason: 'card declined',
      attemptsMade: 2,
    });
  });

  it('rejects at once when the failed job was removed by removeOnFail', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('card declined')));
    const job = await queue.add('charge', {}, { removeOnFail: true });

    await expect(waitForJobState(queue, job, 'completed')).rejects.toMatchObject({
      name: 'JobFailedError',
      failedReason: 'card declined',
    });
  });

  it('keeps waiting for a failed job that was retried', async () => {
    const queue = createQueue();
    const gate = createGate();
    let runs = 0;
    startWorker(queue, async () => {
      runs += 1;
      if (runs === 1) throw new Error('first run');
      await gate.opened;
    });
    const added = await queue.add('flaky', {});
    const failed = await waitForJobState(queue, added, 'failed');
    await failed.retry();

    const waiting = waitForJobState(queue, added, 'completed');
    await waitForJobState(queue, added, 'active');
    gate.open();

    expect(await (await waiting).isCompleted()).toBe(true);
  });

  it('times out with the expected and the current state', async () => {
    const queue = createQueue();
    const job = await queue.add('later', {}, { delay: 60_000 });

    const waiting = waitForJobState(queue, job, ['active', 'completed'], { timeout: 100 });

    await expect(waiting).rejects.toThrow(WaitTimeoutError);
    await expect(waiting).rejects.toThrow(
      'did not become active or completed within 100 ms: its state is "delayed" (no worker is connected to the queue)',
    );
  });

  it('times out when the job does not exist', async () => {
    await expect(
      waitForJobState(createQueue(), 'missing', 'completed', { timeout: 100 }),
    ).rejects.toThrow('no such job in the queue');
  });

  it('rejects an empty list of states, which could never be reached', async () => {
    await expect(waitForJobState(createQueue(), '1', [])).rejects.toThrow(TypeError);
  });

  it('does not blame the queue for a job that is already running or finished', async () => {
    const queue = createQueue();
    const gate = createGate();
    startWorker(queue, () => gate.opened);
    const job = await queue.add('slow', {});
    await waitForJobState(queue, job, 'active');
    await queue.pause();
    await queue.add('blocked', {});

    await expect(waitForJobState(queue, job, 'failed', { timeout: 100 })).rejects.toThrow(
      'its state is "active"\n',
    );
    gate.open();
    await waitForJobState(queue, job, 'completed');
    await expect(waitForJobState(queue, job, 'failed', { timeout: 100 })).rejects.toThrow(
      'its state is "completed"\n',
    );
  });
});
