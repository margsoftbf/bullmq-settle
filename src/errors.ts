export interface FlowResult {
  name: string;
  queueName: string;
  jobId: string;
  state: string;
  returnvalue?: unknown;
  failedReason?: string;
  children: FlowResult[];
}

export interface JobFailure {
  failedReason: string;
  attemptsMade?: number;
  stacktrace?: string[];
}

export class WaitTimeoutError extends Error {
  override readonly name = 'WaitTimeoutError';
}

const describeAttempts = (count: number | undefined): string =>
  count ? ` after ${count} ${count === 1 ? 'attempt' : 'attempts'}` : '';

export class JobFailedError extends Error {
  override readonly name = 'JobFailedError';
  readonly jobId: string;
  readonly failedReason: string;
  readonly attemptsMade: number | undefined;
  readonly stacktrace: string[];

  constructor(queueName: string, jobId: string, failure: JobFailure) {
    super(
      `Job ${jobId} in queue "${queueName}" failed${describeAttempts(failure.attemptsMade)}: ${failure.failedReason || '(empty message)'}`,
    );
    this.jobId = jobId;
    this.failedReason = failure.failedReason;
    this.attemptsMade = failure.attemptsMade;
    this.stacktrace = failure.stacktrace ?? [];
  }
}

export class JobNotAddedError extends Error {
  override readonly name = 'JobNotAddedError';
}

export class UnexpectedJobError extends Error {
  override readonly name = 'UnexpectedJobError';
}

export class FlowFailedError extends Error {
  override readonly name = 'FlowFailedError';
  readonly flow: FlowResult;

  constructor(message: string, flow: FlowResult) {
    super(message);
    this.flow = flow;
  }
}

export class JobSchedulerNotFoundError extends Error {
  override readonly name = 'JobSchedulerNotFoundError';
}

export class EventHistoryError extends Error {
  override readonly name = 'EventHistoryError';
}
