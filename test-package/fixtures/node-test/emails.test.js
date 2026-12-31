const assert = require('node:assert/strict');
const { test } = require('node:test');
const { createTestHarness, readEvents, waitForJob } = require('bullmq-settle');

const connection = {
  host: process.env.REDIS_HOST ?? '127.0.0.1',
  port: Number(process.env.REDIS_PORT ?? 6390),
};

test('delivers the email after an outage', async (t) => {
  const harness = createTestHarness({ connection });
  t.after(() => harness.close());
  const queue = harness.createQueue('emails');
  let isDown = true;
  harness.startWorker(queue, async () => {
    if (!isDown) return 'msg-1';
    isDown = false;
    throw new Error('SMTP down');
  });
  const job = await queue.add('welcome', {}, { attempts: 2, backoff: 60_000 });

  assert.equal(await waitForJob(queue, job, { skipDelays: true }), 'msg-1');

  const events = await readEvents(queue, job);
  assert.equal(events.filter(({ name }) => name === 'active').length, 2);
});
