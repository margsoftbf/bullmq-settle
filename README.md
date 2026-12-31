# bullmq-settle

[![CI](https://github.com/margsoftbf/bullmq-settle/actions/workflows/ci.yml/badge.svg)](https://github.com/margsoftbf/bullmq-settle/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Test helpers for teams that run [BullMQ](https://docs.bullmq.io) queues and want to test them on a real Redis, without sleeps and hand-written polling.

**Before**: short delays just for the test, a polling loop and manual cleanup.

```ts
it('delivers the email after an outage', async () => {
  const queue = new Queue('emails', { connection });
  const worker = new Worker('emails', processor, { connection });
  mailer.send.mockRejectedValueOnce(new Error('SMTP down'));

  const job = await queue.add('welcome', { to: 'ada@example.com' }, { attempts: 3, backoff: 100 });
  for (let i = 0; i < 40 && !(await job.isCompleted()); i += 1) {
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  expect(await job.getState()).toBe('completed');
  await worker.close();
  await queue.obliterate({ force: true });
  await queue.close();
});
```

When it fails, the message is only something like `expected 'delayed' to be 'completed'`, and the test leaves its worker and jobs behind.

**After**: the backoff from production, no loop, and cleanup also when the test fails. This version checks the result and the number of runs too.

```ts
it('delivers the email after an outage', async () => {
  await using harness = createTestHarness({ connection });
  const queue = harness.createQueue<Email, Delivery>('emails');
  harness.startWorker(queue, processor);
  mailer.send.mockRejectedValueOnce(new Error('SMTP down'));

  const job = await queue.add(
    'welcome',
    { to: 'ada@example.com' },
    { attempts: 3, backoff: 60_000 },
  );

  expect(await waitForJob(queue, job, { skipDelays: true })).toEqual({ messageId: 'msg-1' });
  await expect(queue).toHaveStartedJob(job, 2);
});
```

## Quick start

With Redis on port 6379 and the library and `ioredis` [installed](#install):

```ts
import { createTestHarness, waitForJob } from 'bullmq-settle';

await using harness = createTestHarness({ connection: { host: '127.0.0.1', port: 6379 } });
const queue = harness.createQueue<{ n: number }, number>('numbers');
harness.startWorker(queue, async (job) => job.data.n * 2);
console.log(await waitForJob(queue, await queue.add('double', { n: 21 })));
```

It prints `42`. The harness gives every test its own prefix, so tests can run in parallel. The matchers are added with `expect.extend(queueMatchers)` from `bullmq-settle/vitest` or `bullmq-settle/jest`.

## When a test fails

The same test without `skipDelays`:

```text
WaitTimeoutError: Job 1 in queue "emails" did not finish within 4000 ms: its state is "delayed", use skipDelays to run it now
Timeline:
  +0 ms  added welcome
  +0 ms  waiting
  +1 ms  active
  +2 ms  delayed for 60000 ms
```

A flow with a failed child:

```text
WaitTimeoutError: Flow "order" did not finish within 4000 ms: the root job is "waiting-children"
  order (orders): waiting-children
    charge-card (payments): failed, card declined
```

## Install

The first release is not on npm yet. Until then, run `npm ci && npm run build && npm pack` in this repository and install the tarball. After the release:

```sh
npm install --save-dev bullmq-settle
```

BullMQ 6 does not install a Redis client by itself. If your project does not have one yet, add `ioredis`.

Requires Node.js 22+ and BullMQ 5.30+ or 6 (peer dependency) with the Redis backend. Ships ESM, CommonJS and types. The matchers need Vitest or Jest. Everything else works in any test runner.

## API overview

| Task                       | Use                                                                                           | Details                                                                |
| -------------------------- | --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Set up and clean up        | `createTestHarness`, `resetQueue`                                                             | [Harness](docs/api.md#harness), [`resetQueue`](docs/api.md#resetqueue) |
| Wait                       | `waitForJob`, `waitForJobState`, `waitForEvent`, `waitForIdle`, `waitForFlow`                 | [Waiting](docs/api.md#waiting)                                         |
| Skip delays, run schedules | [`skipDelays`](docs/api.md#waitforjob), `promoteDelayed`, `runScheduledJob`                   | [Running jobs](docs/api.md#running-jobs)                               |
| Run a processor            | [`harness.runJob`](docs/api.md#runjob), `processAll`, `simulateWorkerCrash`                   | [Running jobs](docs/api.md#running-jobs)                               |
| Check what was added       | `expectJobAdded`, `expectNoJobAdded`, `expectJobScheduler`, `listNextRuns`                    | [Checking](docs/api.md#checking)                                       |
| Check what happened        | `toHaveCompletedJob`, `toHaveFailedJob`, `toHaveStartedJob`, `toHavePeakConcurrency` and more | [Matchers](docs/api.md#matchers)                                       |
| See the history            | `readEvents`, `formatTimeline`, `readFlow`, `formatFlow`                                      | [Diagnostics](docs/api.md#diagnostics)                                 |

## Documentation

- [Recipes](docs/recipes.md): retries, delays, schedulers, flows, crashes, shutdown, rate limits, sandboxed processors, NestJS and more
- [Troubleshooting](docs/troubleshooting.md): what common errors of BullMQ in tests mean
- [API](docs/api.md)
- [Comparison](docs/comparison.md) with `waitUntilFinished`, mocks and in-memory fakes
- [Limitations](docs/limitations.md)
- Example projects: [a small shop](examples/shop) with emails, orders and a daily report, and [a NestJS module](examples/nestjs)

## How it works

Most helpers poll Redis for the current state instead of listening for events, so a job that finished a moment before the call is not missed. When a job is already gone, for example because of `removeOnComplete`, the result comes from the event stream that BullMQ keeps for every queue. Timelines and history matchers read the same stream.

## Roadmap

The version is 0.x: the library works and is tested, but names and options may still change.

- First release on npm.
- `waitForJobState` that stops early when the job has already failed for good.
- Exact rate limit messages that know the `limiter` of the worker.
- Tests on a Redis Cluster with several nodes.
- Support for the PostgreSQL backend of BullMQ 6.
- Tests on Bun.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
