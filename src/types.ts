import type { Job, JobType, Queue } from 'bullmq';

export interface InspectableQueue<J extends Job = Job> extends Pick<
  Queue,
  | 'name'
  | 'qualifiedName'
  | 'opts'
  | 'getJobState'
  | 'getJobCounts'
  | 'getJobCountByTypes'
  | 'getWorkersCount'
  | 'getRateLimitTtl'
  | 'isPaused'
> {
  getJob(jobId: string): Promise<J | undefined>;
  getJobs(types: JobType[]): Promise<(J | undefined)[]>;
}

export interface WaitOptions {
  timeout?: number;
  interval?: number;
}
