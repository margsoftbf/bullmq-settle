import { describe, expect, it } from 'vitest';
import { expectJobAdded, JobNotAddedError, waitForIdle } from '../src/index.js';
import { createQueue, sleep, startWorker } from './setup.js';

describe('expectJobAdded', () => {
  it('returns the job that matches the name and part of the data', async () => {
    const queue = createQueue<{ to: string; template: string }>();
    await queue.add('send-email', { to: 'a@example.com', template: 'welcome' });
    await queue.add('send-email', { to: 'b@example.com', template: 'welcome' });

    const job = await expectJobAdded(queue, 'send-email', { data: { to: 'b@example.com' } });

    expect(job.data).toEqual({ to: 'b@example.com', template: 'welcome' });
  });

  it('matches a Date against its stored JSON form', async () => {
    const queue = createQueue();
    const day = new Date('2026-12-31T00:00:00.000Z');
    await queue.add('report', { range: { from: day }, tags: ['a', 'b'] });

    await expect(
      expectJobAdded(queue, 'report', { data: { range: { from: day }, tags: ['a', 'b'] } }),
    ).resolves.toBeDefined();
  });

  it('waits for a job that is added a moment later', async () => {
    const queue = createQueue();
    await Promise.all([
      expect(expectJobAdded(queue, 'late')).resolves.toBeDefined(),
      sleep(100).then(() => queue.add('late', {})),
    ]);
  });

  it('finds delayed and completed jobs', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.resolve());
    await queue.add('done', {});
    await queue.add('scheduled', {}, { delay: 60_000 });
    await waitForIdle(queue, { delayedJobs: 'ignore' });

    await expect(expectJobAdded(queue, 'done')).resolves.toBeDefined();
    await expect(expectJobAdded(queue, 'scheduled')).resolves.toBeDefined();
  });

  it('lists the jobs it found when nothing matches', async () => {
    const queue = createQueue();
    await queue.add('send-sms', { to: '123' });

    const expecting = expectJobAdded(queue, 'send-email', { data: { to: 'a' }, timeout: 100 });

    await expect(expecting).rejects.toThrow(JobNotAddedError);
    await expect(expecting).rejects.toThrow(
      `Expected job "send-email" with data {"to":"a"} in queue "${queue.name}", but found "send-sms" {"to":"123"}`,
    );
  });

  it('shows the whole expectation and every job of a short list', async () => {
    const queue = createQueue();
    await queue.add('welcome', { to: 'ada' });

    const missing = expectJobAdded(queue, 'welcome', { data: { to: undefined }, timeout: 100 });

    await expect(missing).rejects.toThrow('job "welcome" with data {"to":"(undefined)"}');
    await expect(missing).rejects.toThrow(/found "welcome" \{"to":"ada"\}$/);
  });

  it('shortens a long list of jobs', async () => {
    const queue = createQueue();
    await queue.addBulk(Array.from({ length: 7 }, (_, index) => ({ name: 'other', data: index })));

    await expect(expectJobAdded(queue, 'missing', { timeout: 100 })).rejects.toThrow('and 2 more');
  });

  it('checks the options of the job', async () => {
    const queue = createQueue();
    await queue.add('sync', {}, { attempts: 3, backoff: 1_000 });

    await expect(
      expectJobAdded(queue, 'sync', { opts: { attempts: 3, backoff: { delay: 1_000 } } }),
    ).resolves.toBeDefined();
    await expect(
      expectJobAdded(queue, 'sync', { data: {}, opts: { attempts: 5 }, timeout: 100 }),
    ).rejects.toThrow(/with data {} and options {"attempts":5} .* with options {.*"attempts":3/);
  });

  it('says when the queue has no jobs', async () => {
    await expect(expectJobAdded(createQueue(), 'any', { timeout: 500 })).rejects.toThrow(
      'but the queue has no jobs',
    );
  });

  it('refuses to compare values that JSON cannot store', async () => {
    const queue = createQueue();
    await queue.add('message', { id: 1 });

    await expect(expectJobAdded(queue, 'message', { data: /anything/ })).rejects.toThrow(TypeError);
  });
});
