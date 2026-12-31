# API

- [Harness](#harness): [`createTestHarness`](#createtestharness), [`runJob`](#runjob)
- [Waiting](#waiting): [`waitForJob`](#waitforjob), [`waitForJobState`](#waitforjobstate), [`waitForEvent`](#waitforevent), [`waitForIdle`](#waitforidle), [`waitForFlow`](#waitforflow)
- [Running jobs](#running-jobs): [`processAll`](#processall), [`promoteDelayed`](#promotedelayed), [`runScheduledJob`](#runscheduledjob), [`simulateWorkerCrash`](#simulateworkercrash)
- [Checking](#checking): [`expectJobAdded`](#expectjobadded), [`expectNoJobAdded`](#expectnojobadded), [`expectJobScheduler`](#expectjobscheduler), [`listNextRuns`](#listnextruns)
- [Matchers](#matchers)
- [Diagnostics](#diagnostics): [`readEvents` and `formatTimeline`](#readevents-and-formattimeline), [`readFlow` and `formatFlow`](#readflow-and-formatflow)
- [Cleaning](#cleaning): [`resetQueue`](#resetqueue)
- [Errors](#errors)

Every helper that waits accepts `timeout` and `interval` in milliseconds. The default timeout is 4000 (1000 for `expectJobAdded`), the default interval is 20. Vitest and Jest stop a test after 5000 ms by default. If you raise `timeout`, raise the limit of the test as well, otherwise the test ends before the helper can explain what went wrong.

## Harness

### `createTestHarness`

```ts
const harness = createTestHarness({ connection, prefix, closeTimeout });
```

| Option         | Default            |                                                                                        |
| -------------- | ------------------ | -------------------------------------------------------------------------------------- |
| `connection`   | required           | BullMQ connection options or a [shared client](limitations.md) of `ioredis` or `redis` |
| `prefix`       | `test-<random id>` | keeps parallel tests apart, even when queues share a name                              |
| `closeTimeout` | 3000               | how long `close` waits for running jobs, then for their workers                        |

| Member                                    |                                                                           |
| ----------------------------------------- | ------------------------------------------------------------------------- |
| `createQueue(name, options?)`             | a real `Queue`, typed as `createQueue<Data, Result, Name>`                |
| `startWorker(queue, processor, options?)` | a real `Worker`; the processor is a function or the path or URL of a file |
| `createFlowProducer()`                    | a `FlowProducer` with the same prefix                                     |
| `runJob(processor, options)`              | see below                                                                 |
| `prefix`                                  | pass it to application code that creates its own queues                   |
| `workerErrors`                            | errors emitted by the workers, for example a lost lock                    |
| `close()`                                 | stops workers, removes the data of its queues and closes connections      |

`close` can be called many times. It rejects with an `AggregateError` when something did not close, for example when a processor never finished, and with an `Error` when Redis does not respond. A closed harness cannot be used again, so create one for every test. The harness also works with `await using`.

Only queues created with `createQueue` are cleaned. If a flow adds jobs to another queue, create that queue in the harness too.

### `runJob`

```ts
const { result, job, logs, progress } = await harness.runJob(processor, {
  data: { path: 'cat.png' },
  name: 'resize',
  opts: { attempts: 3 },
});
```

Runs one job in a private queue. `result` is the value returned by the processor, before BullMQ turns it into JSON. If the job fails, it rejects with the error thrown by the processor. Accepts the options of `waitForJob`, so `skipDelays: true` skips the backoff between attempts. `removeOnComplete` and `removeOnFail` have no effect here: the job stays until the harness is closed.

## Waiting

### `waitForJob`

```ts
const result = await waitForJob(queue, jobOrId, { timeout, interval, skipDelays });
```

- Resolves with the return value, typed from the queue.
- Throws a `TypeError` for a job object from another queue, because ids are unique only within a queue.
- Rejects with `JobFailedError` once the job has failed for good. For a job already removed by `removeOnFail` only `failedReason` is known.
- Rejects with `WaitTimeoutError` when the time is up.
- With an id, the job may even be added after the call.
- `skipDelays: true` promotes the job whenever it is delayed, also between retries.

### `waitForJobState`

```ts
const job = await waitForJobState(queue, jobOrId, 'delayed');
const finished = await waitForJobState(queue, jobOrId, ['completed', 'failed']);
```

Resolves with the fresh job. Rejects with `JobFailedError` as soon as the job has failed for good, unless `'failed'` is one of the expected states. To wait for a failed job that runs again, call `job.retry()` first.

### `waitForEvent`

```ts
const event = await waitForEvent(queue, 'progress', { job, payload: { data: { done: 2 } } });
```

Resolves with the first matching event in the history of the queue, also one from before the call, so a short state cannot be missed. `job` and `payload` are optional, and `payload` matches partially. The names are those of the job events in `QueueEvents`: `added`, `active`, `progress`, `stalled`, `completed`, `failed` and so on. See [`readEvents`](#readevents-and-formattimeline) for the fields.

### `waitForIdle`

```ts
await waitForIdle(queue);
await waitForIdle([orders, invoices, emails], { delayedJobs: 'skip' });
```

Resolves when there are no waiting, prioritized, active or waiting-children jobs. Failed jobs count as finished. `delayedJobs` decides about delayed ones. It has three values, so it is not the boolean `skipDelays` of `waitForJob`:

| Value      |                                                                   |
| ---------- | ----------------------------------------------------------------- |
| `'wait'`   | default, waits until they are done                                |
| `'skip'`   | promotes them, and treats the next run of a job scheduler as idle |
| `'ignore'` | leaves them in the queue                                          |

### `waitForFlow`

```ts
const tree = await waitForFlow([orders, payments], flow, { skipDelays: true });
```

Takes the `JobNode` returned by `FlowProducer.add` and all queues used by the flow. Resolves with a `FlowResult` when the root job completes: `name`, `queueName`, `jobId`, `state`, `returnvalue`, `failedReason` and `children`. Rejects with `FlowFailedError` when the root job fails.

## Running jobs

### `processAll`

```ts
const { completed, failed } = await processAll(queue, processor, { concurrency: 1 });
```

Not to be confused with `queue.drain()` of BullMQ, which removes waiting jobs. `processAll` runs them with a temporary worker, from a function or from the path or URL of a file: retries, delayed jobs and jobs added along the way. Accepts the options of `waitForIdle`, with `delayedJobs: 'skip'` as the default. `failed` has only jobs that failed for good.

### `promoteDelayed`

```ts
const count = await promoteDelayed(queue);
```

Promotes delayed jobs once and resolves with their number. Leaves the next run of a job scheduler alone.

### `runScheduledJob`

```ts
const job = await runScheduledJob(queue, 'daily-report');
```

Promotes the next run of a job scheduler and resolves with its job. The scheduler stays registered. Throws when there is no next run, for example because the scheduler reached its `limit`.

### `simulateWorkerCrash`

```ts
const job = await simulateWorkerCrash(queue, { processor, maxStalledCount: 1 });
```

Takes the next job, abandons it as if the process had died, and resolves with the job once BullMQ has put it back. With `processor`, the crash comes after the processor has done its work and before its result is saved. If the processor rejects, so does the helper. `timeout` applies to the processor and to the recovery separately. A job that crashed more than `maxStalledCount` times fails: at once with BullMQ 5.30, and when the next worker takes it with newer releases. Call it before you start a worker: it throws if the queue already has one.

## Checking

### `expectJobAdded`

```ts
const job = await expectJobAdded(queue, 'welcome', { data: { to: 'ada@example.com' } });
```

`data` and `opts` (the options of the job, such as `attempts` or `delay`) are optional and match partially:

- extra keys in the job are fine, arrays must have the same length,
- a `Date` and other objects with `toJSON` match their JSON form,
- `undefined` as a value means that the key must be missing,
- `expect.any(String)` and similar matchers work,
- values that JSON cannot store (`RegExp`, `Map`, `Error`, `NaN`, a promise without `await`) throw a `TypeError` instead of passing by accident.

When nothing matches, `JobNotAddedError` lists the jobs that are in the queue.

### `expectNoJobAdded`

Takes the same `data` and `opts`, checks the queue once and rejects with `UnexpectedJobError` if a matching job is there.

### `expectJobScheduler`

```ts
const scheduler = await expectJobScheduler(queue, 'daily-report', {
  pattern: '0 7 * * 1-5',
  tz: 'Europe/Warsaw',
  name: 'send-report',
  data: { audience: 'all' },
});
scheduler.nextRunAt; // Date
scheduler.nextJob; // Job, or undefined while a worker is starting it
```

All expectations are optional. `every` is available for interval schedules.

### `listNextRuns`

```ts
const runs = listNextRuns('0 7 * * 1-5', {
  tz: 'Europe/Warsaw',
  from: new Date('2026-03-26T12:00:00Z'),
  count: 3,
});
```

Returns the dates on which BullMQ would run a cron pattern, calculated by BullMQ itself and without Redis. `from` defaults to now, `count` to 5. Throws a `TypeError` for a pattern or a time zone that BullMQ does not accept. A custom `repeatStrategy` is not taken into account.

## Matchers

```ts
import { queueMatchers } from 'bullmq-settle/vitest'; // or 'bullmq-settle/jest'

expect.extend(queueMatchers);
```

In a CommonJS project with Jest, put it in a file listed in `setupFilesAfterEnv`:

```js
const { queueMatchers } = require('bullmq-settle/jest');

expect.extend(queueMatchers);
```

| Matcher                                 |                                                                              |
| --------------------------------------- | ---------------------------------------------------------------------------- |
| `toHaveJob(name, data?)`                | waits up to one second for the job; `.not` checks once                       |
| `toHaveJobCount(count, state)`          | checks once                                                                  |
| `toHaveCompletedJob(job, returnvalue?)` | waits for the job, then compares the result partially                        |
| `toHaveFailedJob(job, reason?)`         | waits for the job; `reason` is a part of the message or a `RegExp`           |
| `toHaveStartedJob(job, times)`          | waits for the job, then counts how many times it was started                 |
| `toHaveJobProgress(job, progress)`      | waits for the job; any reported progress may match                           |
| `toHaveStartedInOrder(names)`           | compares the names of all started jobs; a retried job counts once            |
| `toHavePeakConcurrency(peak)`           | the largest number of jobs that were active at the same time, in all workers |
| `toHaveDeduplicated(id, times?)`        | counts jobs dropped because of a deduplication id                            |
| `toHaveJobScheduler(id, expected?)`     | see `expectJobScheduler`                                                     |

"Waits for the job" means up to 4 seconds. For a slower job, or to use `skipDelays`, call `waitForJob` first.

All matchers are asynchronous, so remember the `await`. Every matcher supports `.not`.

CI tests the matchers with Vitest 5 and Jest 30. Vitest 3.2 and 4 were checked by hand and need `skipLibCheck` turned on.

## Diagnostics

### `readEvents` and `formatTimeline`

```ts
const events = await readEvents(queue, job);
console.log(formatTimeline(events));
```

`readEvents` returns the event history of a queue or of one job: `name`, `jobId`, `timestamp` and `payload`. It works for removed jobs too. If Redis does not return the history within 4 seconds, it throws an `EventHistoryError` instead of returning an empty list. The matchers behave in the same way, also with `.not`.

BullMQ stores the fields of `payload` as text, except for `data` and `returnvalue`, which are parsed. Newer releases turn `delay` into a number, so read it with `Number(payload.delay)`. The most useful ones:

| Event               | Fields                                                    |
| ------------------- | --------------------------------------------------------- |
| `added`             | `name`                                                    |
| `delayed`           | `delay`: when the job will run, not for how long it waits |
| `progress`          | `data`                                                    |
| `completed`         | `returnvalue`                                             |
| `failed`            | `failedReason`                                            |
| `retries-exhausted` | `attemptsMade`                                            |
| `deduplicated`      | `deduplicationId`, `deduplicatedJobId`                    |

### `readFlow` and `formatFlow`

`readFlow(queues, flow)` returns the current tree without waiting. `formatFlow(tree)` turns it into text.

## Cleaning

### `resetQueue`

```ts
afterEach(() => resetQueue(queue));
```

For queues that live longer than one test. Pauses the queue, lets running jobs finish, then removes all jobs, job schedulers, the event history, an active rate limit and the deduplication ids of the removed jobs. The queue is ready to use afterwards, also with the same worker.

It also clears settings of the whole queue: a pause, global concurrency and a global rate limit. Set them again after the reset if a test needs them.

A bare `queue.obliterate({ force: true })` deletes jobs that are still running, so the worker reports `Missing key for job` and the old job leaks into the next test.

This deletes data. Point it only at a Redis meant for tests.

## Errors

| Error                       | Extra fields                                          |
| --------------------------- | ----------------------------------------------------- |
| `WaitTimeoutError`          |                                                       |
| `JobFailedError`            | `jobId`, `failedReason`, `attemptsMade`, `stacktrace` |
| `FlowFailedError`           | `flow`                                                |
| `JobNotAddedError`          |                                                       |
| `UnexpectedJobError`        |                                                       |
| `JobSchedulerNotFoundError` |                                                       |
| `EventHistoryError`         | `cause`                                               |
