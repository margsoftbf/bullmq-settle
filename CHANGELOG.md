# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `createTestHarness` with isolated queues, workers and flows, automatic cleanup and `runJob`.
- `waitForJob`, `waitForJobState`, `waitForEvent`, `waitForIdle` and `waitForFlow`.
- `waitForJobState` rejects with `JobFailedError` as soon as the job has failed for good, unless `'failed'` is one of the expected states.
- `processAll` to process a queue in place.
- `skipDelays`, `promoteDelayed` and `runScheduledJob` to test delays, backoff and job schedulers without waiting.
- `simulateWorkerCrash` to test that a job survives a worker that died, before or after its work was done.
- Sandboxed processors in the harness and in `processAll`.
- `expectJobAdded`, `expectNoJobAdded` and `expectJobScheduler`.
- `listNextRuns` to check a cron pattern and its time zone.
- `resetQueue` to clean a queue between tests while its worker keeps running.
- Ten matchers for Vitest and Jest.
- `readEvents`, `formatTimeline`, `readFlow` and `formatFlow`. Timeout errors include a timeline and the likely cause, such as a paused or rate limited queue.
- Support for BullMQ 5.30+ and 6, with connection options or a shared client of `ioredis` or `redis`.
