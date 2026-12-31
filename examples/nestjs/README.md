# Example: NestJS

A sign-up service that adds a job and a `WorkerHost` that sends the email. The test starts the real module and only replaces the mailer.

The harness gives the application its prefix through `BullModule.forRoot`, so tests do not see each other's jobs and nothing in the application has to change.

```sh
docker run --rm -d -p 6390:6379 redis:8-alpine
npm install
npm test
```

Until the first release is on npm, install the library from a tarball first, as described in the [main README](../../README.md#install).
