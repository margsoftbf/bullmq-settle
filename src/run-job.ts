import type { Job, JobsOptions, Queue, Worker } from 'bullmq';
import { JobFailedError } from './errors.js';
import { resolveJobId } from './internal/job-id.js';
import { wrapProcessor } from './internal/wrap-processor.js';
import { waitForJob, type WaitForJobOptions } from './wait-for-job.js';

export interface RunJobOptions<Data> extends WaitForJobOptions {
  data: Data;
  name?: string;
  opts?: JobsOptions;
}

export interface JobRun<Data = unknown, Result = unknown> {
  result: Result;
  job: Job<Data, Result>;
  logs: string[];
  progress: Job['progress'][];
}

// The result stays out of the job's type here. Otherwise TypeScript could not infer it from a
// processor written directly in the call.
export type JobProcessor<Data, Result> = (
  job: Job<Data>,
  token?: string,
  signal?: AbortSignal,
) => Promise<Result>;

type StartWorker = <Data, Result>(
  queue: Queue<Data, Result>,
  processor: JobProcessor<Data, Result>,
) => Pick<Worker, 'on' | 'close'>;

type Attempt<Data, Result> =
  | { job: Job<Data, Result>; status: 'started' }
  | { job: Job<Data, Result>; status: 'completed'; result: Result }
  | { job: Job<Data, Result>; status: 'failed'; error: unknown };

const DEFAULT_NAME = 'job';

const recordAttempts = <Data, Result>(
  processor: JobProcessor<Data, Result>,
  record: (attempt: Attempt<Data, Result>) => void,
): JobProcessor<Data, Result> =>
  wrapProcessor<JobProcessor<Data, Result>>(processor, async (startedJob, ...rest) => {
    const job = startedJob as Job<Data, Result>;
    record({ job, status: 'started' });
    try {
      const result = await processor(startedJob, ...rest);
      record({ job, status: 'completed', result });
      return result;
    } catch (error) {
      record({ job, status: 'failed', error });
      throw error;
    }
  });

const readCompleted = <Data, Result>(
  attempts: Attempt<Data, Result>[],
): Pick<JobRun<Data, Result>, 'job' | 'result'> => {
  const last = attempts.at(-1);
  if (last?.status !== 'completed') throw new Error('The job completed without the processor');
  const { job, result } = last;
  // BullMQ replaces falsy results such as 0 with undefined on the worker's copy of the job.
  job.returnvalue = result;
  return { job, result };
};

// The generic types of Queue.add depend on conditional types that stay unresolved inside a generic
// function, so the job is added through the plain signature.
const addJob = (
  queue: Pick<Queue, 'add'>,
  name: string,
  data: unknown,
  options?: JobsOptions,
): Promise<Job> =>
  // A removed job would take its logs with it.
  queue.add(name, data, { ...options, removeOnComplete: false, removeOnFail: false });

export const runJobInQueue = async <Data, Result>(
  queue: Queue<Data, Result>,
  processor: JobProcessor<Data, Result>,
  { data, name = DEFAULT_NAME, opts, ...waitOptions }: RunJobOptions<Data>,
  startWorker: StartWorker,
): Promise<JobRun<Data, Result>> => {
  const attempts: Attempt<Data, Result>[] = [];
  const progress: Job['progress'][] = [];
  const worker = startWorker<Data, Result>(
    queue,
    recordAttempts(processor, (attempt) => attempts.push(attempt)),
  );
  worker.on('progress', (_job, value) => {
    // A processor may report the same object again after changing it.
    progress.push(JSON.parse(JSON.stringify(value)) as Job['progress']);
  });

  let isFinished = false;
  try {
    const jobId = resolveJobId(queue, await addJob(queue, name, data, opts));
    await waitForJob(queue, jobId, waitOptions);
    isFinished = true;
    const { logs } = await queue.getJobLogs(jobId);
    return { ...readCompleted(attempts), logs, progress };
  } catch (error) {
    isFinished ||= error instanceof JobFailedError;
    const last = attempts.at(-1);
    // The test should see the processor's own error, not its text copied through Redis.
    throw error instanceof JobFailedError && last?.status === 'failed' ? last.error : error;
  } finally {
    // After a timeout the processor may be stuck, and a graceful close would wait for it forever.
    await worker.close(!isFinished);
  }
};
