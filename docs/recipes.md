# Recipes

Every recipe assumes a new harness for each test, a worker started with `harness.startWorker` unless the example starts one itself or uses `processAll` or `simulateWorkerCrash`, and, where matchers are used, `expect.extend(queueMatchers)`.

```ts
let harness: TestHarness;

beforeEach(() => {
  harness = createTestHarness({ connection: { host: '127.0.0.1', port: 6379 } });
});
afterEach(() => harness.close());
```

- [Retries and backoff](#retries-and-backoff)
- [Delayed jobs](#delayed-jobs)
- [Job schedulers](#job-schedulers)
- [Flows](#flows)
- [A processor on its own](#a-processor-on-its-own)
- [Code that only adds jobs](#code-that-only-adds-jobs)
- [A worker that dies in the middle of a job](#a-worker-that-dies-in-the-middle-of-a-job)
- [A shutdown in the middle of a job](#a-shutdown-in-the-middle-of-a-job)
- [A job that is cancelled](#a-job-that-is-cancelled)
- [A job that works in steps](#a-job-that-works-in-steps)
- [Rate limits](#rate-limits)
- [Sandboxed processors](#sandboxed-processors)
- [Jobs that must not run side by side](#jobs-that-must-not-run-side-by-side)
- [Priorities and order](#priorities-and-order)
- [Deduplication](#deduplication)
- [Several queues in a chain](#several-queues-in-a-chain)
- [An application that creates its own queues](#an-application-that-creates-its-own-queues)
- [A queue as a Vitest fixture](#a-queue-as-a-vitest-fixture)
- [NestJS](#nestjs)
- [Redis in CI](#redis-in-ci)

## Retries and backoff

`skipDelays` promotes the job every time it waits for its next attempt, so an hour of backoff takes milliseconds.

```ts
mailer.send.mockRejectedValueOnce(new Error('SMTP down'));
harness.startWorker(queue, createEmailProcessor(mailer));

const job = await queue.add(
  'welcome',
  { to: 'ada@example.com' },
  { attempts: 5, backoff: { type: 'exponential', delay: 60_000 } },
);

await waitForJob(queue, job, { skipDelays: true });
await expect(queue).toHaveStartedJob(job, 2);
```

To check the moment between two attempts, wait for the `delayed` state instead:

```ts
const waiting = await waitForJobState(queue, job, 'delayed');
expect(waiting.failedReason).toBe('SMTP down');
```

To check every pause of the backoff, let the job fail more than once and read the pauses from the history. The event has the time of the next attempt, so subtract its own time:

```ts
const events = await readEvents(queue, job);
const pauses = events
  .filter(({ name }) => name === 'delayed')
  .map(({ payload, timestamp }) => Math.round((Number(payload.delay) - timestamp) / 1_000));

expect(pauses).toEqual([60, 120]); // after two failed attempts
```

## Delayed jobs

```ts
await scheduleReminder(queue, { inDays: 7 });

const job = await expectJobAdded(queue, 'reminder');
expect(job.opts.delay).toBe(7 * 24 * 3_600_000);

await waitForJob(queue, job, { skipDelays: true });
```

`expectJobAdded` can check the options as well: `{ opts: { attempts: 3, delay: 60_000 } }`.

`promoteDelayed(queue)` promotes delayed jobs once and returns how many it promoted. It leaves the next run of a job scheduler alone, but promotes the retries of a run that has already started.

## Job schedulers

Check that the schedule is registered, then run it without waiting for the clock:

```ts
await expectJobScheduler(queue, 'daily-report', { pattern: '0 7 * * 1-5', tz: 'Europe/Warsaw' });

const job = await runScheduledJob(queue, 'daily-report');
await waitForJob(queue, job);
```

To check that a pattern means what you think, also around weekends and changes to summer time, list its dates. This needs no Redis:

```ts
const [friday, monday] = listNextRuns('0 7 * * 1-5', {
  tz: 'Europe/Warsaw',
  from: new Date('2026-03-26T12:00:00Z'),
});

expect(friday).toEqual(new Date('2026-03-27T06:00:00Z'));
expect(monday).toEqual(new Date('2026-03-30T05:00:00Z'));
```

A scheduler that has not reached its `limit` or end date always has its next run waiting as a delayed job, so a plain `waitForIdle(queue)` never ends. Use `waitForIdle(queue, { delayedJobs: 'skip' })`: it runs one-off delayed jobs and treats future scheduled runs as idle.

## Flows

Pass every queue that takes part in the flow. The result is the whole tree.

```ts
const flow = await placeOrder(flows, order);

const result = await waitForFlow([orders, payments, emails], flow, { skipDelays: true });

expect(result.returnvalue).toEqual({ messageId: 'msg-1' });
expect(result.children[0]?.returnvalue).toBe('order A-1 completed');
```

If the application adds the flow itself and you have no `JobNode`, find the root job and ask BullMQ for its tree. Do this before you start the workers, because `getFlow` cannot load a child that was already removed:

```ts
await app.placeOrder(order);

const root = await expectJobAdded(orders, 'order');
const flow = await harness.createFlowProducer().getFlow({
  id: root.id ?? '',
  queueName: 'orders',
  prefix: harness.prefix,
});

harness.startWorker(orders, shipOrder);
harness.startWorker(payments, chargeCard);
await waitForFlow([orders, payments], flow);
```

`getFlow` returns at most 20 children per job and 10 levels. Pass `maxChildren` and `depth` for a larger flow, otherwise `waitForFlow` does not see the rest.

When the root job fails, `waitForFlow` rejects with `FlowFailedError`. The tree is in the message and in `error.flow`.

A child that fails without `failParentOnFailure`, `ignoreDependencyOnFailure` or a similar option leaves its parent in `waiting-children` forever. The timeout message shows which child it was:

```text
WaitTimeoutError: Flow "order" did not finish within 4000 ms: the root job is "waiting-children"
  order (orders): waiting-children
    charge-card (payments): failed, card declined
```

## A processor on its own

`runJob` gives the processor a real `Job`, so `job.log`, `job.updateProgress` and `attemptsMade` all work. Nothing has to be mocked.

```ts
const { result, logs, progress } = await harness.runJob(resizeImage, {
  data: { path: 'cat.png' },
});

expect(result.width).toBe(800);
expect(progress).toEqual([50, 100]);
```

If the processor throws, `runJob` rejects with the very same error object:

```ts
await expect(harness.runJob(resizeImage, { data: { path: 'missing.png' } })).rejects.toBeInstanceOf(
  FileNotFoundError,
);
```

## Code that only adds jobs

No worker is needed:

```ts
await signUp({ email: 'ada@example.com' });

await expect(emails).toHaveJob('welcome', { to: 'ada@example.com' });
await expect(emails).not.toHaveJob('invoice');
```

To see what would happen next, process the queue in place:

```ts
const { completed, failed } = await processAll(emails, createEmailProcessor(mailer));
```

`processAll` starts a temporary worker, runs everything including retries and jobs added along the way, and stops the worker.

## A worker that dies in the middle of a job

BullMQ gives a job back when its worker disappears, so a processor can run twice for one job. The worst moment is after the work is done and before the result is saved. Reproduce it and check that the second run is harmless:

```ts
const processor = createPaymentProcessor(gateway);
const job = await queue.add('charge', { orderId: 7 });

await simulateWorkerCrash(queue, { processor });
harness.startWorker(queue, processor);
await waitForJob(queue, job);

expect(gateway.charges).toHaveLength(1);
```

Without `processor` the job is taken and lost before any work was done.

A job that crashed too often fails instead. With BullMQ 5.30 this happens at once, with newer releases when the next worker takes the job, so start one before you wait:

```ts
const job = await simulateWorkerCrash(queue, { maxStalledCount: 0 });
harness.startWorker(queue, processor);

await expect(queue).toHaveFailedJob(job, 'job stalled more than allowable limit');
```

## A shutdown in the middle of a job

`worker.close()` waits for the running job and takes no new ones:

```ts
const canFinish = Promise.withResolvers<void>();
const worker = harness.startWorker(queue, () => canFinish.promise);
const running = await queue.add('first', {});
const waiting = await queue.add('second', {});
await waitForJobState(queue, running, 'active');

const closing = worker.close();
canFinish.resolve();
await closing;

await expect(queue).toHaveCompletedJob(running);
await waitForJobState(queue, waiting, 'waiting');
```

## A job that is cancelled

`worker.cancelJob` aborts the signal that the processor receives as its third parameter. BullMQ passes it only to processors that declare this parameter. It returns `false` until the worker runs the job, so the example repeats the call. BullMQ 5.30 does not have this method yet.

```ts
const worker = harness.startWorker(queue, exportReport);
const job = await queue.add('export', {}, { attempts: 3 });

await expect.poll(() => worker.cancelJob(job.id ?? '')).toBe(true);

await expect(queue).toHaveFailedJob(job, 'cancelled by the user');
await expect(queue).toHaveStartedJob(job, 1);
```

A cancelled job is retried like any failed job. In this example it is not, because `exportReport` rejects with an `UnrecoverableError` when the signal is aborted.

## A job that works in steps

A processor that calls `job.moveToDelayed` and throws `DelayedError` can be tested without waiting:

```ts
const { result, job } = await harness.runJob(importReport, {
  data: { step: 'request' },
  skipDelays: true,
});

expect(result).toBe('imported');
expect(job.data.step).toBe('download');
```

## Rate limits

A processor that hits the limit of an external API calls `queue.rateLimit` and throws `RateLimitError`. Take the duration from the configuration and make it short in tests, because a worker that has hit a limit waits for real:

```ts
harness.startWorker(queue, createSyncProcessor({ api, pauseFor: 100 }), {
  limiter: { max: 10, duration: 1_000 },
});
const job = await queue.add('sync', {});

await waitForJob(queue, job);
await expect(queue).toHaveStartedJob(job, 2);
```

## Sandboxed processors

Pass the path or the URL of the compiled file. The harness and `processAll` run it in a separate process, as BullMQ does in production:

```ts
harness.startWorker(queue, new URL('../dist/resize.js', import.meta.url));

expect(await waitForJob(queue, job)).toEqual({ width: 800 });
```

## Jobs that must not run side by side

The `concurrency` of a worker limits only that worker. A limit for all of them is set on the queue. Start two workers to see the difference:

```ts
await queue.setGlobalConcurrency(1);
harness.startWorker(queue, processor, { concurrency: 5 });
harness.startWorker(queue, processor, { concurrency: 5 });
await queue.addBulk(jobs);
await waitForIdle(queue);

await expect(queue).toHavePeakConcurrency(1);
```

Without the limit the same test has to fail, so try it once with the line removed. If it still passes, the jobs are too short to meet.

## Priorities and order

```ts
await queue.add('low', {}, { priority: 10 });
await queue.add('high', {}, { priority: 1 });
await processAll(queue, processor);

await expect(queue).toHaveStartedInOrder(['high', 'low']);
```

## Deduplication

With no worker running:

```ts
await requestImport('customer-1');
await requestImport('customer-1');

await expect(imports).toHaveJobCount(1, 'waiting');
await expect(imports).toHaveDeduplicated('customer-1', 1);
```

A debounced job, where the last request wins, needs a delay together with `extend` and `replace`, which BullMQ 5.30 does not have yet:

```ts
await requestIndexing({ version: 1 });
await requestIndexing({ version: 2 });

const { completed } = await processAll(queue, indexProduct);

expect(completed.map(({ data }) => data.version)).toEqual([2]);
```

With a `ttl` the same request is accepted again after some time. Instead of waiting, remove the key as if it had expired:

```ts
await imports.removeDeduplicationKey('customer-1');
await requestImport('customer-1');

await expect(imports).toHaveJobCount(2, 'waiting');
```

A job with an id that is already in the queue is ignored without an error. BullMQ reports it with a different event:

```ts
await createInvoice(7);
await createInvoice(7);

await waitForEvent(invoices, 'duplicated', { job: 'invoice-7' });
await expect(invoices).toHaveJobCount(1, 'waiting');
```

## Several queues in a chain

```ts
await orders.add('order', { id: 1 });
await waitForIdle([orders, invoices, emails]);
```

## An application that creates its own queues

Give the application the prefix of the harness. Queues with the same name in the harness then see the same jobs, and the harness removes them at the end.

```ts
const harness = createTestHarness({ connection });
const app = createApp({ redis: connection, queuePrefix: harness.prefix });
const emails = harness.createQueue('emails');

await app.signUp({ email: 'ada@example.com' });
await expect(emails).toHaveJob('welcome');

await app.close();
await harness.close();
```

In real tests close both in `afterEach`, the application first, so that they are closed also when the test fails.

Create every queue of the application in the harness, also those that the test does not look at. The harness removes only the queues it knows.

If the application has no setting for the prefix, use its own queue object with the helpers and call `resetQueue(queue)` between tests.

## A queue as a Vitest fixture

When many tests need the same setup, move it to a fixture. Each test still gets its own queue:

```ts
import { it as base } from 'vitest';

export const it = base.extend<{ harness: TestHarness; emails: Queue }>({
  harness: async ({}, use) => {
    await using harness = createTestHarness({ connection });
    await use(harness);
  },
  emails: async ({ harness }, use) => {
    await use(harness.createQueue('emails'));
  },
});

it('adds a welcome email', async ({ emails }) => {
  await signUp(emails, 'ada@example.com');
  await expect(emails).toHaveJob('welcome');
});
```

## NestJS

Set the prefix in the root module (a complete project is in [examples/nestjs](../examples/nestjs)):

```ts
const harness = createTestHarness({ connection });
const moduleRef = await Test.createTestingModule({
  imports: [
    BullModule.forRoot({ connection, prefix: harness.prefix }),
    BullModule.registerQueue({ name: 'emails' }),
  ],
  providers: [SignUpService, EmailProcessor],
}).compile();
const app = await moduleRef.init();
const emails = harness.createQueue('emails');

await app.get(SignUpService).signUp('ada@example.com');
await waitForIdle(emails);
await expect(emails).toHaveJobCount(1, 'completed');

await app.close();
await harness.close();
```

## Redis in CI

GitHub Actions can start Redis next to the job. The health check makes the steps wait until it is ready:

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      redis:
        image: redis:8-alpine
        ports:
          - 6379:6379
        options: >-
          --health-cmd "redis-cli ping"
          --health-interval 2s
          --health-timeout 3s
          --health-retries 20
```

One Redis is enough for test files that run in parallel, because every harness has its own prefix.
