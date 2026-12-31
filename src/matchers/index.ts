import {
  toHaveStartedJob,
  toHaveCompletedJob,
  toHaveFailedJob,
  toHaveJobProgress,
} from './job-results.js';
import { toHaveJob, toHaveJobCount, toHaveJobScheduler } from './queue-content.js';
import {
  toHaveDeduplicated,
  toHavePeakConcurrency,
  toHaveStartedInOrder,
} from './queue-history.js';

export type { QueueAssertions } from './types.js';

export const queueMatchers = {
  toHaveJob,
  toHaveJobCount,
  toHaveCompletedJob,
  toHaveFailedJob,
  toHaveStartedJob,
  toHaveJobProgress,
  toHaveStartedInOrder,
  toHavePeakConcurrency,
  toHaveDeduplicated,
  toHaveJobScheduler,
};
