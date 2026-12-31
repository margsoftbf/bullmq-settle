import * as bullmq from 'bullmq';
import { createClient } from 'redis';
import { beforeAll, describe, expect, it, onTestFinished } from 'vitest';
import {
  createTestHarness,
  processAll,
  resetQueue,
  waitForFlow,
  waitForJob,
} from '../src/index.js';
import { queueMatchers } from '../src/vitest.js';
import { connection } from './setup.js';

beforeAll(() => {
  expect.extend(queueMatchers);
});

// BullMQ 5.30 does not have this function yet.
const createNodeRedisClient = Reflect.get(bullmq, 'createNodeRedisClient') as
  ((client: object) => bullmq.ConnectionOptions) | undefined;

// BullMQ 6 accepts the client itself, late releases of BullMQ 5 only a wrapped one.
const VARIANTS = [
  {
    variant: 'plain',
    isSupported: 'createRedisBackendFactory' in bullmq,
    wrap: (client: object): bullmq.ConnectionOptions => client,
  },
  {
    variant: 'wrapped',
    isSupported: createNodeRedisClient !== undefined,
    wrap: (client: object): bullmq.ConnectionOptions => createNodeRedisClient?.(client) ?? client,
  },
];

describe.each(VARIANTS)(
  'a shared $variant client of the redis package',
  ({ isSupported, wrap }) => {
    const startHarness = async () => {
      const client = createClient({ socket: { host: connection.host, port: connection.port } });
      await client.connect();
      const harness = createTestHarness({ connection: wrap(client) });
      onTestFinished(async () => {
        await harness.close();
        expect(await client.ping()).toBe('PONG');
        client.destroy();
      });
      return harness;
    };

    it.runIf(isSupported)('works with retries, history and a reset', async () => {
      const harness = await startHarness();
      const queue = harness.createQueue('emails');
      let isDown = true;
      harness.startWorker(queue, () => {
        if (!isDown) return Promise.resolve('sent');
        isDown = false;
        return Promise.reject(new Error('SMTP down'));
      });
      const job = await queue.add('welcome', {}, { attempts: 2, backoff: 60_000 });

      expect(await waitForJob(queue, job, { skipDelays: true })).toBe('sent');
      await expect(queue).toHaveStartedJob(job, 2);

      await resetQueue(queue);
      await expect(queue).toHaveJobCount(0, 'completed');
    });

    it.runIf(isSupported)('works with processAll and removed jobs', async () => {
      const queue = (await startHarness()).createQueue('emails');
      const job = await queue.add('welcome', {}, { removeOnComplete: true });

      const { completed } = await processAll(queue, () => Promise.resolve('sent'));

      expect(completed).toHaveLength(1);
      expect(await waitForJob(queue, job)).toBe('sent');
    });

    it.runIf(isSupported)('works with flows', async () => {
      const harness = await startHarness();
      const orders = harness.createQueue('orders');
      const payments = harness.createQueue('payments');
      harness.startWorker(orders, () => Promise.resolve('shipped'));
      harness.startWorker(payments, () => Promise.resolve('paid'));

      const flow = await harness.createFlowProducer().add({
        name: 'order',
        queueName: 'orders',
        children: [{ name: 'charge', queueName: 'payments' }],
      });

      expect((await waitForFlow([orders, payments], flow)).returnvalue).toBe('shipped');
    });
  },
);
