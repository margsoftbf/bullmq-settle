# Comparison

## `job.waitUntilFinished()`

BullMQ's own method is fine when you already have a `QueueEvents` instance and the job stays in Redis. In tests, `waitForJob` saves you a few things:

|                                           | `waitUntilFinished`                | `waitForJob`                                     |
| ----------------------------------------- | ---------------------------------- | ------------------------------------------------ |
| Extra setup                               | create and close a `QueueEvents`   | none                                             |
| Job already removed by `removeOnComplete` | rejects with `Missing key for job` | returns the result from the event history        |
| Only the job id is known                  | fetch the job first                | pass the id                                      |
| Retries with a long backoff               | waits for real                     | `skipDelays: true`                               |
| Timeout message                           | job name and id                    | state, likely cause and a timeline of the job    |
| Failure                                   | plain `Error`                      | `JobFailedError` with attempts and a stack trace |

`waitUntilFinished` listens for events, so it reacts a few milliseconds sooner. That matters in production code, not in a test.

## `sleep(5000)`

A fixed sleep is too short on a slow CI machine and too long everywhere else. When it is too short, the test fails with an assertion that says nothing about the queue.

## A mocked queue

`{ add: vi.fn() }` checks that your code called a function. It does not notice a job id that BullMQ rejects, data that does not survive JSON, wrong retry options, a deduplication id that drops the second job or a flow that never finishes.

Mocks still make sense for unit tests of code that adds a job as a side effect.

## An in-memory fake

An in-memory fake is faster and needs no Docker, so it is a good fit for unit tests. The price is that a fake re-implements BullMQ, and most of BullMQ lives in Lua scripts that run inside Redis. Behaviour such as locks, stalled jobs, rate limits and flows can differ from the real thing.

|                        | Mock | In-memory fake | bullmq-settle        |
| ---------------------- | ---- | -------------- | -------------------- |
| Needs Redis            | no   | no             | yes                  |
| Time per test          | none | very short     | tens of milliseconds |
| Runs BullMQ's own code | no   | no             | yes                  |

A common split: unit tests with a mock or a fake, and one integration test per queue with this library.
