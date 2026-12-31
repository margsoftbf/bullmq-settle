import { beforeAll, describe, expect, it } from 'vitest';
import { waitForIdle } from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { createQueue, sleep, startWorker } from './setup.js';

beforeAll(() => {
  expect.extend(queueMatchers);
});

describe('toHaveJob', () => {
  it('passes for a matching job, also with asymmetric matchers', async () => {
    const queue = createQueue();
    await queue.add('welcome', { to: 'ada@example.com', sentAt: 123 });

    await expect(queue).toHaveJob('welcome');
    await expect(queue).toHaveJob('welcome', {
      to: expect.stringContaining('@') as string,
      sentAt: expect.any(Number) as number,
    });
  });

  it('waits for a job that is added a moment later', async () => {
    const queue = createQueue();
    await Promise.all([
      expect(queue).toHaveJob('late'),
      sleep(100).then(() => queue.add('late', {})),
    ]);
  });

  it('fails with a list of the jobs it found', async () => {
    const queue = createQueue();
    await queue.add('welcome', { to: 1 });

    await expect(
      expect(queue).toHaveJob('welcome', { to: expect.any(String) as string }),
    ).rejects.toThrow('with data {"to":"Any<String>"}');
  });

  it('supports .not', async () => {
    const queue = createQueue();
    await queue.add('welcome', { to: 'a' });

    await expect(queue).not.toHaveJob('welcome', { to: 'b' });
    await expect(expect(queue).not.toHaveJob('welcome')).rejects.toThrow(
      'Expected no job "welcome"',
    );
  });

  it('does not hide errors other than a missing job', async () => {
    const queue = createQueue();
    const broken = {
      name: queue.name,
      getJobs: () => Promise.reject(new Error('connection lost')),
    };

    await expect(expect(broken).toHaveJob('welcome')).rejects.toThrow('connection lost');
  });
});

describe('toHaveJobCount', () => {
  it('compares the number of jobs in a state', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('boom')));
    await queue.add('broken', {});
    await waitForIdle(queue);

    await expect(queue).toHaveJobCount(1, 'failed');
    await expect(queue).not.toHaveJobCount(1, 'completed');
  });

  it('fails with the actual number', async () => {
    const queue = createQueue();
    await queue.add('one', {});

    await expect(expect(queue).toHaveJobCount(2, 'waiting')).rejects.toThrow(
      'to have 2 waiting jobs, but it has 1',
    );
    await expect(expect(queue).not.toHaveJobCount(1, 'waiting')).rejects.toThrow(
      'not to have 1 waiting jobs, but it has 1',
    );
  });
});
