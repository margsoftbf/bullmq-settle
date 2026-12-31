import { Queue } from 'bullmq';
import { expect, it, onTestFinished } from 'vitest';
import { waitForEvent, waitForJob } from '../src/index.js';
import { createQueue } from './setup.js';

const RUNNER_TIMEOUT = 5_000;

const expectExplanation = async (waiting: Promise<unknown>, message: string): Promise<void> => {
  const startedAt = performance.now();
  await expect(waiting).rejects.toThrow(message);
  expect(performance.now() - startedAt).toBeLessThan(RUNNER_TIMEOUT);
};

const createUnreachableQueue = (): Queue => {
  const queue = new Queue('unreachable', { connection: { host: '127.0.0.1', port: 1 } });
  queue.on('error', () => undefined);
  onTestFinished(() => queue.close());
  return queue;
};

// Vitest and Jest stop a test after 5 seconds by default and would hide the message.
it('explains a timeout before the test runner gives up', async () => {
  const queue = createQueue();
  const job = await queue.add('welcome', {});

  await expectExplanation(waitForJob(queue, job), 'Timeline:');
});

it('does the same when Redis is down', async () => {
  await Promise.all([
    expectExplanation(waitForJob(createUnreachableQueue(), '1'), 'Redis did not respond'),
    expectExplanation(waitForEvent(createUnreachableQueue(), 'completed'), 'ECONNREFUSED'),
  ]);
});
