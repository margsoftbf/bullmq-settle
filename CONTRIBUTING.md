# Contributing

Bug reports and pull requests are welcome. For a new feature, please open an issue first, so we can agree on the API.

## Setup

You need Node.js 22.18 or newer and Docker.

```sh
npm ci
npm run redis:up
npm test
```

Redis runs on port 6390, so it does not collide with one you already have. `REDIS_HOST` and `REDIS_PORT` point the tests at another instance.

## Checks

| Command                                 |                                                                 |
| --------------------------------------- | --------------------------------------------------------------- |
| `npm test`                              | tests on a real Redis and type tests                            |
| `npm run test:coverage`                 | the same with coverage thresholds                               |
| `npm run lint`, `npm run typecheck`     | code quality                                                    |
| `npm run format`                        | formatting                                                      |
| `npm run build && npm run test:package` | installs the packed library into fresh projects and `examples/` |

CI runs the tests on Node.js 22 and 24 with BullMQ 5.30, 5 and 6. The packed library is tested on Node.js 24 with BullMQ 5.30 and 6; set `BULLMQ_VERSION` to choose the version locally.

## Code

- `src/` has one public feature per file, `src/internal/` has the parts they share.
- Tests use a real Redis. A stub is fine only for timing that Redis cannot reproduce on demand.
- A bug fix comes with a test that fails without it.
- An error message should tell the reader what to do next.
- Comments explain why, not what.
- Add user-visible changes to `CHANGELOG.md`.
