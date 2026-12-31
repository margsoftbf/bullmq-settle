import type { Job, JobType } from 'bullmq';
import type { JobSchedulerMatch } from '../job-schedulers.js';

export interface MatcherContext {
  isNot?: boolean;
}

export interface MatcherResult {
  pass: boolean;
  message: () => string;
}

export interface QueueAssertions {
  toHaveJob(name: string, data?: unknown): Promise<void>;
  toHaveJobCount(count: number, state: JobType): Promise<void>;
  toHaveCompletedJob(job: Job | string, returnvalue?: unknown): Promise<void>;
  toHaveFailedJob(job: Job | string, reason?: string | RegExp): Promise<void>;
  toHaveStartedJob(job: Job | string, times: number): Promise<void>;
  toHaveJobProgress(job: Job | string, progress: unknown): Promise<void>;
  toHaveStartedInOrder(names: string[]): Promise<void>;
  toHavePeakConcurrency(peak: number): Promise<void>;
  toHaveDeduplicated(deduplicationId: string, times?: number): Promise<void>;
  toHaveJobScheduler(schedulerId: string, expected?: JobSchedulerMatch): Promise<void>;
}
