import process from 'node:process';
import { setInterval } from 'node:timers';

import { DelayedError } from 'bullmq';

// BullMQ leaves a stuck sandbox running when the test process is stopped.
process.once('disconnect', () => process.exit());

export default async (job, token) => {
  const { name, data } = job;
  if (name === 'stuck') {
    await job.updateProgress(process.pid);
    await new Promise(() => setInterval(() => undefined, 1_000));
  }
  if (name === 'later') {
    await job.moveToDelayed(Date.now() + 60_000, token);
    throw new DelayedError();
  }
  if (name === 'broken') throw new Error('no such number');
  return data.n * 2;
};
