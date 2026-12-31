import { beforeAll, describe, expect, it } from 'vitest';
import { processAll, waitForJob } from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { createQueue, startWorker } from './setup.js';

beforeAll(() => {
  expect.extend(queueMatchers);
});

describe('job result matchers', () => {
  it('check the result of a completed job', async () => {
    const queue = createQueue<object, { id: number; ok: boolean }>();
    startWorker(queue, () => Promise.resolve({ id: 1, ok: true }));
    const job = await queue.add('import', {});

    await expect(queue).toHaveCompletedJob(job);
    await expect(queue).toHaveCompletedJob(job, { ok: true });
    await expect(queue).not.toHaveCompletedJob(job, { ok: false });
    await expect(queue).not.toHaveFailedJob(job);
    await expect(expect(queue).toHaveCompletedJob(job, { ok: false })).rejects.toThrow(
      'to complete with {"ok":false}, but it completed with {"id":1,"ok":true}',
    );
    await expect(
      expect(queue).toHaveCompletedJob(job, { id: expect.any(String) as string }),
    ).rejects.toThrow('to complete with {"id":"Any<String>"}');
  });

  it('check the reason of a failed job', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('welcome', {});

    await expect(queue).toHaveFailedJob(job);
    await expect(queue).toHaveFailedJob(job, 'SMTP');
    await expect(queue).toHaveFailedJob(job, /down$/);
    await expect(queue).not.toHaveFailedJob(job, 'timeout');
    const reused = /SMTP/g;
    await expect(queue).toHaveFailedJob(job, reused);
    await expect(queue).toHaveFailedJob(job, reused);
    await expect(expect(queue).toHaveCompletedJob(job)).rejects.toThrow('but it failed: SMTP down');
    await expect(expect(queue).not.toHaveFailedJob(job)).rejects.toThrow('not to fail');
  });

  it.each([false, true])(
    'check a failure with an empty message, removed: %s',
    async (removeOnFail) => {
      const queue = createQueue();
      startWorker(queue, () => Promise.reject(new Error('')));
      const job = await queue.add('payment', {}, { removeOnFail });

      await expect(queue).toHaveFailedJob(job, /^$/);
      await expect(queue).not.toHaveFailedJob(job, 'declined');
      await expect(waitForJob(queue, job)).rejects.toThrow(': (empty message)');
    },
  );

  it('refuse numbers and values that could never match', async () => {
    const queue = createQueue();

    await expect(expect(queue).not.toHaveStartedJob('1', Number.NaN)).rejects.toThrow(TypeError);
    await expect(expect(queue).not.toHavePeakConcurrency(-1)).rejects.toThrow(TypeError);
    await expect(expect(queue).not.toHaveDeduplicated('id', 1.5)).rejects.toThrow(TypeError);
    await expect(expect(queue).toHaveJobProgress('1', undefined)).rejects.toThrow(TypeError);
  });

  it('describe a job that completed although it should have failed', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.resolve('sent'));
    const job = await queue.add('welcome', {});

    await expect(expect(queue).toHaveFailedJob(job)).rejects.toThrow(
      `Expected job 1 in queue "${queue.name}" to fail, but it completed with "sent"`,
    );
  });

  it('refuse a reason that is neither text nor a regular expression', async () => {
    const reason = expect.stringContaining('declined') as string;

    await expect(expect(createQueue()).not.toHaveFailedJob('1', reason)).rejects.toThrow(
      'must be a string or a RegExp',
    );
  });

  it('refuse an unknown state and a count that is not an integer', async () => {
    const queue = createQueue();

    await expect(expect(queue).toHaveJobCount(0, 'complete' as 'completed')).rejects.toThrow(
      '"state" must be one of',
    );
    for (const count of [Number.NaN, -1, 1.5]) {
      await expect(expect(queue).not.toHaveJobCount(count, 'failed')).rejects.toThrow(
        '"count" must be zero or a positive integer',
      );
    }
  });

  it('count starts and show the timeline when the number differs', async () => {
    const queue = createQueue();
    startWorker(queue, (job) =>
      job.attemptsMade < 2 ? Promise.reject(new Error('flaky')) : Promise.resolve(),
    );
    const job = await queue.add('sync', {}, { attempts: 3, removeOnComplete: true });

    await expect(queue).toHaveStartedJob(job, 3);
    await expect(expect(queue).toHaveStartedJob(job, 1)).rejects.toThrow(
      /be started 1 times, but it was started 3 times\n.*added sync/,
    );
  });

  it('see every reported progress', async () => {
    const queue = createQueue();
    startWorker(queue, async (job) => {
      await job.updateProgress(10);
      await job.updateProgress({ done: 5, total: 5 });
    });
    const job = await queue.add('import', {});

    await expect(queue).toHaveJobProgress(job, 10);
    await expect(queue).toHaveJobProgress(job, { done: 5 });
    await expect(expect(queue).toHaveJobProgress(job, 99)).rejects.toThrow(
      'report progress 99, but it reported [10,{"done":5,"total":5}]',
    );
  });
});

describe('queue history matchers', () => {
  it('check the order set by priorities', async () => {
    const queue = createQueue();
    await queue.add('low', {}, { priority: 10 });
    await queue.add('high', {}, { priority: 1 });
    await queue.add('normal', {});
    await processAll(queue, () => Promise.resolve());

    await expect(queue).toHaveStartedInOrder(['normal', 'high', 'low']);
    await expect(expect(queue).toHaveStartedInOrder(['low', 'high', 'normal'])).rejects.toThrow(
      'but they started as ["normal","high","low"]',
    );
  });

  it('list a retried job once', async () => {
    const queue = createQueue();
    await queue.add('flaky', {}, { attempts: 2 });
    await queue.add('steady', {});
    await processAll(queue, ({ name, attemptsMade }) =>
      name === 'flaky' && attemptsMade === 0
        ? Promise.reject(new Error('timeout'))
        : Promise.resolve(),
    );

    await expect(queue).toHaveStartedInOrder(['flaky', 'steady']);
  });

  it('count a job with a reused id every time', async () => {
    const queue = createQueue();
    const options = { jobId: 'same', removeOnComplete: true };
    for (const name of ['first', 'second']) {
      await queue.add(name, {}, options);
      await processAll(queue, () => Promise.resolve());
    }

    await expect(queue).toHaveStartedInOrder(['first', 'second']);
  });

  it('count deduplicated jobs', async () => {
    const queue = createQueue();
    const options = { deduplication: { id: 'import-1' } };
    await queue.add('import', {}, options);
    await queue.add('import', {}, options);
    await queue.add('import', {}, options);

    await expect(queue).toHaveDeduplicated('import-1');
    await expect(queue).toHaveDeduplicated('import-1', 2);
    await expect(queue).not.toHaveDeduplicated('import-2');
    await expect(expect(queue).toHaveDeduplicated('import-1', 5)).rejects.toThrow(
      'to deduplicate "import-1" 5 times, but it did so 2 times',
    );
  });

  it('check job schedulers', async () => {
    const queue = createQueue();
    await queue.upsertJobScheduler('digest', { pattern: '0 8 * * *' });

    await expect(queue).toHaveJobScheduler('digest', { pattern: '0 8 * * *' });
    await expect(queue).not.toHaveJobScheduler('weekly');
    await expect(expect(queue).toHaveJobScheduler('weekly')).rejects.toThrow('"weekly"');
    await expect(expect(queue).not.toHaveJobScheduler('digest')).rejects.toThrow(
      'Expected no job scheduler "digest"',
    );
  });
});
