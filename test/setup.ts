import { randomUUID } from 'node:crypto';
import {
  FlowProducer,
  Queue,
  Worker,
  type Job,
  type QueueOptions,
  type WorkerOptions,
} from 'bullmq';
import { onTestFinished } from 'vitest';
import type { InspectableQueue } from '../src/index.js';

export const connection = {
  host: process.env.REDIS_HOST ?? '127.0.0.1',
  port: Number(process.env.REDIS_PORT ?? 6390),
  maxRetriesPerRequest: null,
};

export const createQueue = <Data = unknown, Result = unknown>(
  options: Partial<QueueOptions> = {},
): Queue<Data, Result> => {
  const queue = new Queue<Data, Result>(`test-${randomUUID()}`, { connection, ...options });
  onTestFinished(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });
  return queue;
};

export const startWorker = <Data, Result>(
  queue: Queue<Data, Result>,
  processor: (job: Job<Data, Result>) => Promise<Result>,
  options: Partial<Pick<WorkerOptions, 'limiter'>> = {},
): Worker<Data, Result> => {
  const worker = new Worker<Data, Result>(queue.name, processor, {
    ...options,
    connection,
    prefix: queue.opts.prefix,
  });
  onTestFinished(async () => {
    // BullMQ 5.30 leaves an unhandled rejection when a worker is closed before it has connected.
    await worker.waitUntilReady();
    await worker.close();
  });
  return worker;
};

export const sleep = (duration: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, duration);
  });

export const createGate = (): { opened: Promise<void>; open: () => void } => {
  const { promise, resolve } = Promise.withResolvers<undefined>();
  return {
    opened: promise,
    open: () => {
      resolve(undefined);
    },
  };
};

export const addFlow = async (parents: Queue, children: Queue): Promise<void> => {
  const flow = new FlowProducer({ connection, prefix: parents.opts.prefix });
  onTestFinished(() => flow.close());
  await flow.add({
    name: 'parent',
    queueName: parents.name,
    children: [{ name: 'child', queueName: children.name }],
  });
};

export const idleQueue: InspectableQueue = {
  name: 'idle',
  qualifiedName: 'bull:idle',
  opts: { connection },
  getJob: () => Promise.resolve(undefined),
  getJobs: () => Promise.resolve([]),
  getJobState: () => Promise.resolve('unknown'),
  getJobCounts: () => Promise.resolve({}),
  getJobCountByTypes: () => Promise.resolve(0),
  getWorkersCount: () => Promise.resolve(1),
  getRateLimitTtl: () => Promise.resolve(0),
  isPaused: () => Promise.resolve(false),
};
