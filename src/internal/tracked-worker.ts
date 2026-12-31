import { Worker, type Job, type Processor, type WorkerOptions } from 'bullmq';
import { settleWithin } from './settle-within.js';

const FORCED_CLOSE_TIMEOUT = 1_000;

type WorkerProcessor<Data, Result, Name extends string> =
  Processor<Data, Result, Name> | string | URL;

// Data declared as a union makes the job of a queue a union of jobs. Reading its parts through J joins
// them again, while inferring Data and Result directly would pick the first member only.
export type ProcessorOf<J extends Job> = WorkerProcessor<J['data'], J['returnvalue'], J['name']>;
export type WorkerOf<J extends Job> = TrackedWorker<J['data'], J['returnvalue'], J['name']>;

// BullMQ has no way to ask whether a processor is still running, and its events skip some endings, for
// example a job that moved itself to delayed.
export class TrackedWorker<Data, Result, Name extends string> extends Worker<Data, Result, Name> {
  private readonly runs = new Set<Promise<Result>>();

  constructor(
    name: string,
    processor: WorkerProcessor<Data, Result, Name> | null,
    options: WorkerOptions,
  ) {
    super(name, processor, options);
    if (!processor) return;
    const runProcessor = this.processFn;
    this.processFn = (...parameters) => this.track(runProcessor(...parameters));
  }

  // Even a forced close waits up to 30 seconds for the process of a stuck sandbox.
  async forceClose(): Promise<void> {
    await settleWithin(this.close(true), FORCED_CLOSE_TIMEOUT);
  }

  async runsSettled(): Promise<void> {
    await Promise.allSettled(this.runs);
  }

  private async track(run: Promise<Result>): Promise<Result> {
    this.runs.add(run);
    try {
      return await run;
    } finally {
      this.runs.delete(run);
    }
  }
}
