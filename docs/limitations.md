# Limitations

**Polling.** The helpers ask Redis for the state every 20 ms. A state that lasts for a shorter time, usually `active`, can be missed by `waitForJobState`. Use `waitForEvent` for these. Everything based on the event history (`readEvents`, `toHaveStartedJob`, `toHaveStartedInOrder` and so on) does not have this problem.

**Event history.** Results of removed jobs, timelines and history matchers come from the event stream of the queue. BullMQ trims it to about 10,000 events by default. A test that produces more will not see the oldest ones. BullMQ 5.30 does not report that a running job began to wait for its children, so `toHavePeakConcurrency` still counts such a job as active.

**Started jobs.** `toHaveStartedJob`, `toHaveStartedInOrder` and `toHavePeakConcurrency` count how often a worker took the job. BullMQ also takes a job only to mark it as failed, without calling the processor: a parent whose child failed with `failParentOnFailure`, or a job that stalled too often.

**Reused job ids.** If you add a job again with the id of a removed one, `toHaveStartedJob` and `toHaveJobProgress` count the runs of both. A new harness or `resetQueue` between tests solves it.

**Removed jobs.** `expectJobAdded` and `expectNoJobAdded` look at jobs that are in the queue. They cannot see jobs that were processed and removed. Do not start the worker, or keep finished jobs in tests.

**Large queues.** `expectJobAdded` and `expectNoJobAdded` load every job of the queue. That is fine for a test queue.

**Loops between queues.** `waitForIdle` with several queues handles chains (A adds to B, B adds to C) in any order, as long as a job adds its follow-up before it finishes. If queues add jobs to each other in a loop, a very fast job can slip past the checks.

**Fake timers.** They stop the polling. Use real timers in tests that wait for a queue, and `skipDelays` instead of moving the clock.

**`simulateWorkerCrash`** relies on BullMQ's check for stalled jobs, which runs at most once per 30 seconds after a regular worker was connected. Use it in a fresh queue. Its worker holds the lock of the job for 50 ms, so a slower `processor` that calls `job.moveToDelayed` or a similar method gets a `Missing lock` error.

**Sandboxed processors.** When one never finishes, `harness.close()` reports it after `closeTimeout`, but BullMQ kills the process only after another 30 seconds. The same applies to `processAll` after a timeout. On a busy machine even an idle sandbox can take a few seconds to exit, so raise `closeTimeout` and the timeout of the hook if `close` reports that a worker did not close. `runJob` and `simulateWorkerCrash` take functions only.

**Rate limits.** `resetQueue` removes the limit from Redis, but a worker that has already hit it keeps waiting locally, up to 30 seconds. Start a new worker after such a test.

**`resetQueue`** does not touch child jobs in other queues, and it cannot find the deduplication ids of jobs that were removed earlier.

**Internals of BullMQ.** Two features rely on protected members of BullMQ classes: reading the event history (`checkConnectionError`) and waiting for running processors (`processFn`). A minor release of BullMQ may change them. CI runs every week against the newest releases to find out.

**Connections.** Queues are told apart by prefix and name only, so do not use the same prefix in two Redis databases. Set the database of a shared client with the `db` option, because a later `select` is not visible to the library. CI tests connection options, a shared `ioredis` client and a shared client of the `redis` package. BullMQ 5 accepts the latter only in its late releases and wrapped in `createNodeRedisClient`. Redis Cluster was checked by hand on a cluster with one node. It needs a prefix in braces, for example `createTestHarness({ connection: cluster, prefix: '{test-1}' })`, and the prefix has to be different in every test. The PostgreSQL backend of BullMQ 6 is not tested.
