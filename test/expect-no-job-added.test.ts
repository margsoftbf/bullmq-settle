import { describe, expect, it } from 'vitest';
import { expectNoJobAdded, UnexpectedJobError } from '../src/index.js';
import { createQueue } from './setup.js';

describe('expectNoJobAdded', () => {
  it('passes for an empty queue', async () => {
    await expect(expectNoJobAdded(createQueue(), 'send-email')).resolves.toBeUndefined();
  });

  it('passes when only other jobs were added', async () => {
    const queue = createQueue();
    await queue.add('send-sms', { to: 'a' });

    await expect(expectNoJobAdded(queue, 'send-email')).resolves.toBeUndefined();
  });

  it('passes when the job has different data', async () => {
    const queue = createQueue();
    await queue.add('send-email', { to: 'a' });

    await expect(
      expectNoJobAdded(queue, 'send-email', { data: { to: 'b' } }),
    ).resolves.toBeUndefined();
  });

  it('compares a numeric backoff with its stored form', async () => {
    const queue = createQueue();
    await queue.add('sync', {}, { attempts: 3, backoff: 1_000 });

    await expect(expectNoJobAdded(queue, 'sync', { opts: { backoff: 1_000 } })).rejects.toThrow(
      UnexpectedJobError,
    );
    await expect(
      expectNoJobAdded(queue, 'sync', { opts: { backoff: 2_000 } }),
    ).resolves.toBeUndefined();
  });

  it('throws for a backoff that is not a finite number', async () => {
    const queue = createQueue();
    await queue.add('sync', {}, { backoff: { type: 'exponential', delay: 1_000 } });

    await expect(
      expectNoJobAdded(queue, 'sync', { opts: { backoff: Number.NaN } }),
    ).rejects.toThrow(TypeError);
  });

  it('rejects and lists the matching jobs only', async () => {
    const queue = createQueue();
    await queue.add('send-email', { to: 'a' });
    await queue.add('send-sms', { to: 'a' });

    const expecting = expectNoJobAdded(queue, 'send-email', { data: { to: 'a' } });

    await expect(expecting).rejects.toThrow(UnexpectedJobError);
    await expect(expecting).rejects.toThrow(
      `Expected no job "send-email" with data {"to":"a"} in queue "${queue.name}", but found "send-email" {"to":"a"}`,
    );
  });
});
