import { createTestHarness, type TestHarness } from 'bullmq-settle';
import { queueMatchers } from 'bullmq-settle/vitest';
import { expect, onTestFinished } from 'vitest';

expect.extend(queueMatchers);

export const startHarness = (): TestHarness => {
  const harness = createTestHarness({
    connection: {
      host: process.env.REDIS_HOST ?? '127.0.0.1',
      port: Number(process.env.REDIS_PORT ?? 6390),
    },
  });
  onTestFinished(() => harness.close());
  return harness;
};
