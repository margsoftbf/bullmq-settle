# Troubleshooting

Errors that often show up in tests of BullMQ code and what they usually mean.

## The job never finishes

Read the end of the first line of the `WaitTimeoutError`. For a flow, the cause is below the tree, one line for each queue.

- **`no worker is connected to the queue`**: the worker was not started, or it uses another prefix or queue name. If the application starts its own worker, pass it `harness.prefix`.
- **`no such job in the queue`**, or `the queue has no jobs` from `toHaveJob`: the job was added to another queue, prefix or Redis database. Compare `queue.opts.prefix` in the application with `harness.prefix`.
- **`its state is "delayed"`**: the job waits for its delay or for the backoff after a failed attempt. Use `skipDelays: true`.
- **`its state is "active"`**: the processor did not finish, or the worker could not save the result. In the second case the message ends with `the last worker error in this queue`, for example an unknown backoff type. Errors of workers that the application creates are not known to the helpers.
- **`the queue is paused`** or **`the queue may be rate limited for another ... ms`**: something before the test changed the queue, or the worker has a `limiter`. Use a new harness for every test, and a short `duration` for the limiter.

A worker that uses another Redis database but the same prefix and queue name counts as connected, so the message has no cause. Compare the `connection` of both.

## `Test timed out in 5000ms` without an explanation

Either Redis is not running, or the test uses a wrong address. BullMQ then retries forever, so even `await queue.add(...)` never returns, and the only trace is `ECONNREFUSED` in the output. BullMQ 5 may not even print that, unless the test adds `queue.on('error', console.error)`.

Or the test runner gave up before the helper. Several waits in one test add up, so raise the limit of the test, or pass a shorter `timeout` to the helpers.

## Jest does not exit, or Vitest hangs at the end

A connection is still open. `harness.close()` closes everything that the harness created, but not what the application or the test created: a `Queue`, `Worker`, `QueueEvents` or `FlowProducer` made with `new`, and an `ioredis` client passed as `connection`. Close the application first, then the harness, then the client. `jest --detectOpenHandles` often does not list connections to Redis, so go through this list instead.

`await using` closes the harness also when the test fails. Without it, call `harness.close()` in `afterEach`, not at the end of the test.

## `A worker ... is still running a job ... after the test. Its processor never finished`

The processor waits for something that never came, such as a mock without a resolved value. The harness has stopped the worker, but the code of a processor cannot be stopped from the outside.

If the application created the worker, the same mistake shows up as a timeout of the hook that closes the application, because `worker.close()` waits for the job. `harness.close()` is then never reached, and Jest does not exit. In the cleanup of tests the application can call `worker.close(true)`, which does not wait.

## `Missing key for job ... moveToFinished`

The job was deleted while it was running, typically by `queue.obliterate({ force: true })` or `FLUSHDB` between tests. Use `harness.close()` or `resetQueue`, which let running jobs finish first.

## `Missing lock for job ... moveToFinished`

The worker lost the job before it finished, because its lock expired. In tests this is usually a short `lockDuration`, a debugger stopped at a breakpoint, or synchronous code that keeps the worker from renewing the lock.

## `Your redis options maxRetriesPerRequest must be null`

BullMQ requires this from an `ioredis` client that is shared with a worker. Workers of the harness get their own connection and do not need it. A worker that the application creates does: `new Redis({ maxRetriesPerRequest: null })`.
