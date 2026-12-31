import { Queue, Worker } from 'bullmq';
import { expectJobAdded, resetQueue, waitForIdle, waitForJob } from 'bullmq-settle';
import { queueMatchers } from 'bullmq-settle/jest';
import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';

interface Email {
  to: string;
}

const connection = {
  host: process.env.REDIS_HOST ?? '127.0.0.1',
  port: Number(process.env.REDIS_PORT ?? 6390),
  maxRetriesPerRequest: null,
};
const emailQueue = new Queue<Email, { delivered: boolean }>(`package-test-${process.pid}`, {
  connection,
});
let worker: Worker<Email, { delivered: boolean }>;

const signUp = async ({ email }: { email: string }): Promise<void> => {
  await emailQueue.add('welcome', { to: email });
};

beforeAll(() => {
  expect.extend(queueMatchers);
  worker = new Worker<Email, { delivered: boolean }>(
    emailQueue.name,
    () => Promise.resolve({ delivered: true }),
    { connection },
  );
});

afterEach(() => resetQueue(emailQueue));

afterAll(async () => {
  await worker.close();
  await emailQueue.close();
});

it('sends a welcome email after sign-up', async () => {
  await signUp({ email: 'ada@example.com' });

  const job = await expectJobAdded(emailQueue, 'welcome', { data: { to: 'ada@example.com' } });
  const result: { delivered: boolean } = await waitForJob(emailQueue, job);

  expect(result).toEqual({ delivered: true });
});

it('supports the matchers', async () => {
  await signUp({ email: 'ada@example.com' });
  await waitForIdle(emailQueue);

  await expect(emailQueue).toHaveJob('welcome', { to: expect.stringContaining('@') });
  await expect(emailQueue).not.toHaveJob('password-reset');
  await expect(emailQueue).toHaveJobCount(1, 'completed');
});
