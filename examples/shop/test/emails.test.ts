import { processAll, runScheduledJob, waitForJob } from 'bullmq-settle';
import { expect, it, vi } from 'vitest';
import {
  createEmailProcessor,
  EMAIL_OPTIONS,
  sendWelcomeEmail,
  type Delivery,
  type Email,
  type Mailer,
} from '../src/emails.js';
import { REPORT_SCHEDULER, scheduleDailyReport } from '../src/reports.js';
import { startHarness } from './setup.js';

const createMailer = () => ({
  send: vi.fn<Mailer['send']>().mockResolvedValue({ messageId: 'msg-1' }),
});

it('sends one welcome email, even after a double click', async () => {
  const queue = startHarness().createQueue<Email, Delivery>('emails');

  await sendWelcomeEmail(queue, 'ada@example.com');
  await sendWelcomeEmail(queue, 'ada@example.com');

  await expect(queue).toHaveJob('send', { to: 'ada@example.com', template: 'welcome' });
  await expect(queue).toHaveJobCount(1, 'waiting');
  await expect(queue).toHaveDeduplicated('welcome-ada@example.com', 1);
});

it('survives an outage of the mail server without waiting for the backoff', async () => {
  const harness = startHarness();
  const queue = harness.createQueue<Email, Delivery>('emails');
  const mailer = createMailer();
  mailer.send.mockRejectedValueOnce(new Error('SMTP down'));
  mailer.send.mockRejectedValueOnce(new Error('SMTP down'));
  harness.startWorker(queue, createEmailProcessor(mailer));

  const job = await queue.add(
    'send',
    { to: 'ada@example.com', template: 'welcome' },
    EMAIL_OPTIONS,
  );

  expect(await waitForJob(queue, job, { skipDelays: true })).toEqual({ messageId: 'msg-1' });
  await expect(queue).toHaveStartedJob(job, 3);
});

it('does not retry an invalid address', async () => {
  const mailer = createMailer();
  const process = vi.fn(createEmailProcessor(mailer));

  await expect(
    startHarness().runJob(process, {
      data: { to: 'nobody', template: 'welcome' },
      opts: EMAIL_OPTIONS,
    }),
  ).rejects.toThrow('Invalid address: nobody');
  expect(process).toHaveBeenCalledTimes(1);
  expect(mailer.send).not.toHaveBeenCalled();
});

it('sends the daily report without waiting for 7 a.m.', async () => {
  const queue = startHarness().createQueue<Email, Delivery>('emails');
  await scheduleDailyReport(queue, 'boss@example.com');
  await expect(queue).toHaveJobScheduler(REPORT_SCHEDULER, {
    pattern: '0 7 * * 1-5',
    tz: 'Europe/Warsaw',
  });

  await runScheduledJob(queue, REPORT_SCHEDULER);
  const { completed } = await processAll(queue, createEmailProcessor(createMailer()));

  expect(completed.map(({ data }) => data.template)).toEqual(['daily-report']);
});
