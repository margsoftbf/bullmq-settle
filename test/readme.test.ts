import type { Job } from 'bullmq';
import { beforeAll, expect, it, vi } from 'vitest';
import { createTestHarness, waitForJob } from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { connection } from './setup.js';

interface Email {
  to: string;
}

beforeAll(() => {
  expect.extend(queueMatchers);
});

it('runs the main example of the README', async () => {
  const send = vi.fn<(to: string) => Promise<{ messageId: string }>>();
  send.mockResolvedValue({ messageId: 'msg-1' });
  const processor = (job: Job<Email>) => send(job.data.to);
  await using harness = createTestHarness({ connection });
  const queue = harness.createQueue<Email, { messageId: string }>('emails');
  harness.startWorker(queue, processor);
  send.mockRejectedValueOnce(new Error('SMTP down'));

  const job = await queue.add(
    'welcome',
    { to: 'ada@example.com' },
    { attempts: 3, backoff: 60_000 },
  );

  expect(await waitForJob(queue, job, { skipDelays: true })).toEqual({ messageId: 'msg-1' });
  await expect(queue).toHaveStartedJob(job, 2);
});

it('runs the quick start of the README', async () => {
  await using harness = createTestHarness({ connection });
  const queue = harness.createQueue<{ n: number }, number>('numbers');
  harness.startWorker(queue, (job) => Promise.resolve(job.data.n * 2));

  expect(await waitForJob(queue, await queue.add('double', { n: 21 }))).toBe(42);
});
