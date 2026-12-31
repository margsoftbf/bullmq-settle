import { randomUUID } from 'node:crypto';
import {
  FlowProducer,
  Queue,
  type ConnectionOptions,
  type Job,
  type QueueOptions,
  type Worker,
} from 'bullmq';
import { assertNoKeyPrefix } from './internal/connection.js';
import { createWorker, type OwnWorkerOptions } from './internal/create-worker.js';
import { assertPositive } from './internal/poll-until.js';
import { removeLeftovers } from './internal/remove-leftovers.js';
import { isDoneWithin } from './internal/settle-within.js';
import type { TrackedWorker, ProcessorOf } from './internal/tracked-worker.js';
import { runJobInQueue, type JobProcessor, type JobRun, type RunJobOptions } from './run-job.js';
import type { InspectableQueue } from './types.js';

export interface TestHarnessOptions {
  connection: ConnectionOptions;
  prefix?: string;
  closeTimeout?: number;
}

export interface TestHarness extends AsyncDisposable {
  readonly prefix: string;
  readonly workerErrors: readonly Error[];
  createQueue<Data = unknown, Result = unknown, Name extends string = string>(
    name: string,
    options?: Omit<QueueOptions, 'connection' | 'prefix'>,
  ): Queue<Data, Result, Name>;
  startWorker<J extends Job>(
    queue: InspectableQueue<J>,
    processor: ProcessorOf<J>,
    options?: OwnWorkerOptions,
  ): Worker<J['data'], J['returnvalue'], J['name']>;
  createFlowProducer(): FlowProducer;
  runJob<Data, Result>(
    processor: JobProcessor<Data, Result>,
    options: RunJobOptions<Data>,
  ): Promise<JobRun<Data, Result>>;
  close(): Promise<void>;
}

// Hooks of Jest stop after 5 seconds by default. Waiting for a job, forcing its worker to close and
// removing the queues all have to fit in.
const DEFAULT_CLOSE_TIMEOUT = 3_000;
const PROBE_TIMEOUT = 1_000;

const settleAll = async <T>(
  resources: T[],
  action: (resource: T) => Promise<unknown>,
): Promise<unknown[]> => {
  const results = await Promise.allSettled(resources.map(action));
  return results.flatMap((result) =>
    result.status === 'rejected' ? [result.reason as unknown] : [],
  );
};

type StartedWorker = Pick<
  TrackedWorker<unknown, unknown, string>,
  'name' | 'pause' | 'close' | 'forceClose' | 'runsSettled'
>;

const closeWorker = async (worker: StartedWorker, timeout: number): Promise<void> => {
  // BullMQ ignores close(true) after close() was called, so waiting for the running jobs has to come
  // before the decision whether to force it.
  await worker.pause(true);
  if (!(await isDoneWithin(worker.runsSettled(), timeout))) {
    await worker.forceClose();
    throw new Error(
      `A worker of queue "${worker.name}" is still running a job ${timeout} ms after the test. Its processor never finished.`,
    );
  }
  if (await isDoneWithin(worker.close(), timeout)) return;
  throw new Error(`A worker of queue "${worker.name}" did not close within ${timeout} ms.`);
};

const isRedisResponding = (queues: Pick<Queue, 'count'>[]): Promise<boolean> =>
  isDoneWithin(Promise.all(queues.map((queue) => queue.count())), PROBE_TIMEOUT).catch(() => false);

export const createTestHarness = ({
  connection,
  prefix = `test-${randomUUID()}`,
  closeTimeout = DEFAULT_CLOSE_TIMEOUT,
}: TestHarnessOptions): TestHarness => {
  assertPositive('closeTimeout', closeTimeout);
  assertNoKeyPrefix(connection);
  const workerErrors: Error[] = [];
  const workers: StartedWorker[] = [];
  const producers: FlowProducer[] = [];
  const queues: Pick<
    Queue,
    'name' | 'count' | 'getJobs' | 'removeRateLimitKey' | 'obliterate' | 'close'
  >[] = [];
  let closing: Promise<void> | undefined;

  const assertOpen = (): void => {
    if (closing) throw new Error('The test harness is closed. Create a new one for every test.');
  };

  const createQueue: TestHarness['createQueue'] = <Data, Result, Name extends string>(
    name: string,
    options: Omit<QueueOptions, 'connection' | 'prefix'> = {},
  ) => {
    assertOpen();
    const queue = new Queue<Data, Result, Name>(name, { ...options, connection, prefix });
    queues.push(queue);
    return queue;
  };

  const startWorker: TestHarness['startWorker'] = (queue, processor, options) => {
    assertOpen();
    const worker = createWorker(queue, processor, options, (error) => workerErrors.push(error));
    workers.push(worker);
    return worker;
  };

  const createFlowProducer = (): FlowProducer => {
    assertOpen();
    const producer = new FlowProducer({ connection, prefix });
    producers.push(producer);
    return producer;
  };

  const runJob: TestHarness['runJob'] = async <Data, Result>(
    processor: JobProcessor<Data, Result>,
    options: RunJobOptions<Data>,
  ) => {
    const queue = createQueue<Data, Result>(`run-job-${randomUUID()}`);
    return runJobInQueue(queue, processor, options, startWorker);
  };

  const abandonResources = async (): Promise<never> => {
    await settleAll(workers, (worker) => worker.forceClose());
    await settleAll([...producers, ...queues], (resource) =>
      isDoneWithin(resource.close(), PROBE_TIMEOUT),
    );
    throw new Error('The test harness could not clean up, because Redis does not respond');
  };

  const closeResources = async (): Promise<void> => {
    if (!(await isRedisResponding(queues))) return abandonResources();
    // Two objects of the same queue would remove each other's pause while deleting it.
    const uniqueQueues = [...new Map(queues.map((queue) => [queue.name, queue])).values()];
    const errors = [
      ...(await settleAll(workers, (worker) => closeWorker(worker, closeTimeout))),
      ...(await settleAll(producers, (producer) => producer.close())),
      ...(await settleAll(uniqueQueues, (queue) => removeLeftovers(queue))),
      ...(await settleAll(uniqueQueues, (queue) => queue.obliterate({ force: true }))),
      ...(await settleAll(queues, (queue) => queue.close())),
    ];
    if (errors.length > 0)
      throw new AggregateError(errors, 'The test harness did not close cleanly');
  };
  const close = (): Promise<void> => (closing ??= closeResources());

  return {
    prefix,
    workerErrors,
    createQueue,
    startWorker,
    createFlowProducer,
    runJob,
    close,
    [Symbol.asyncDispose]: close,
  };
};
