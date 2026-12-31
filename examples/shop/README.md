# Example: a small shop

Three queues and the tests for them:

- `emails`: retries with exponential backoff, deduplication, an error that must not be retried,
- `orders` and `payments`: a flow that charges the card, completes the order and only then sends the confirmation,
- a daily report registered as a job scheduler.

The backoff in this example adds up to seven minutes and the report runs at 7 a.m. The tests skip all of that and finish in about a second.

```sh
docker run --rm -d -p 6390:6379 redis:8-alpine
npm install
npm test
```

Until the first release is on npm, install the library from a tarball first, as described in the [main README](../../README.md#install).
