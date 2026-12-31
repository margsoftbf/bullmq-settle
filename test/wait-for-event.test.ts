import { describe, expect, it } from 'vitest';
import { waitForEvent, waitForJob, WaitTimeoutError } from '../src/index.js';
import { createQueue, startWorker } from './setup.js';

describe('waitForEvent', () => {
  it('finds an event from before the call, however short the state was', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.resolve());
    const job = await queue.add('welcome', {}, { removeOnComplete: true });
    await waitForJob(queue, job);

    const event = await waitForEvent(queue, 'active', { job });

    expect(event).toMatchObject({ name: 'active', jobId: job.id });
  });

  it('waits for an event that matches the job and the payload', async () => {
    const queue = createQueue();
    const other = await queue.add('other', {});
    const job = await queue.add('import', {});
    const waiting = waitForEvent(queue, 'progress', { job, payload: { data: { done: 2 } } });

    await other.updateProgress({ done: 2 });
    await job.updateProgress({ done: 1 });
    await job.updateProgress({ done: 2, total: 5 });

    expect((await waiting).payload.data).toEqual({ done: 2, total: 5 });
    expect((await waiting).jobId).toBe(job.id);
  });

  it('times out with the expectation and what happened instead', async () => {
    const queue = createQueue();
    const job = await queue.add('welcome', {});

    const waiting = waitForEvent(queue, 'failed', {
      job,
      payload: { failedReason: 'SMTP down' },
      timeout: 200,
    });

    await expect(waiting).rejects.toThrow(WaitTimeoutError);
    await expect(waiting).rejects.toThrow(
      `Event "failed" of job ${job.id ?? ''} with {"failedReason":"SMTP down"} did not appear in queue "${queue.name}" within 200 ms: there was no such event (no worker is connected to the queue)\nTimeline:`,
    );
  });
});
