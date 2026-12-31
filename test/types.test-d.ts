import type { Job, Queue } from 'bullmq';
import { describe, expectTypeOf, it } from 'vitest';
import {
  processAll,
  expectJobAdded,
  runScheduledJob,
  waitForJob,
  waitForJobState,
  type TestHarness,
} from '../src/index.js';

interface Email {
  to: string;
}

declare const queue: Queue<Email, { delivered: boolean }, 'welcome' | 'reset'>;
declare const jobQueue: Queue<Job<Email, number, 'send'>>;
declare const unionQueue: Queue<Email | { phone: number }, string>;
declare const harness: TestHarness;

describe('types', () => {
  it('infer results and data from the queue', () => {
    expectTypeOf(waitForJob(queue, '1')).resolves.toEqualTypeOf<{ delivered: boolean }>();
    expectTypeOf(expectJobAdded(queue, 'welcome'))
      .resolves.toHaveProperty('data')
      .toEqualTypeOf<Email>();
    expectTypeOf(waitForJobState(queue, '1', 'active'))
      .resolves.toHaveProperty('data')
      .toEqualTypeOf<Email>();
    expectTypeOf(runScheduledJob(queue, 'daily'))
      .resolves.toHaveProperty('data')
      .toEqualTypeOf<Email>();
  });

  it('check the processor passed to processAll', () => {
    expectTypeOf(processAll(queue, () => Promise.resolve({ delivered: true })))
      .resolves.toHaveProperty('completed')
      .toExtend<Job<Email, { delivered: boolean }>[]>();
    // @ts-expect-error the processor has to return the result type of the queue
    void processAll(queue, () => Promise.resolve('sent'));
  });

  it('keep data declared as a union in one piece', () => {
    expectTypeOf(processAll(unionQueue, () => Promise.resolve('sent')))
      .resolves.toHaveProperty('completed')
      .toExtend<Job<Email | { phone: number }, string>[]>();
    harness.startWorker(unionQueue, ({ data }) => {
      expectTypeOf(data).toEqualTypeOf<Email | { phone: number }>();
      return Promise.resolve('sent');
    });
  });

  it('infer the result of runJob from the processor', async () => {
    const countLetters = (job: Job<Email>) => Promise.resolve(job.data.to.length);
    const run = await harness.runJob(countLetters, { data: { to: 'ada' } });

    expectTypeOf(run.result).toEqualTypeOf<number>();
    expectTypeOf(run.job.data).toEqualTypeOf<Email>();

    const inline = await harness.runJob(async (job) => Promise.resolve(job.data.n * 2), {
      data: { n: 21 },
    });
    expectTypeOf(inline.result).toEqualTypeOf<number>();
  });

  it('understand queues declared with a job type', () => {
    harness.startWorker(jobQueue, ({ data, name }) => {
      expectTypeOf(data).toEqualTypeOf<Email>();
      expectTypeOf(name).toEqualTypeOf<'send'>();
      return Promise.resolve(1);
    });
  });

  it('allow only real job states', () => {
    // @ts-expect-error BullMQ calls this state "completed"
    void waitForJobState(queue, '1', 'done');
  });
});
