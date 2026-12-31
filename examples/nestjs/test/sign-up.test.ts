import 'reflect-metadata';
import { BullModule } from '@nestjs/bullmq';
import { Test } from '@nestjs/testing';
import { createTestHarness, expectJobAdded, waitForJob } from 'bullmq-settle';
import { queueMatchers } from 'bullmq-settle/vitest';
import { expect, it, onTestFinished, vi } from 'vitest';
import { MAILER, type Mailer } from '../src/mailer.js';
import { SignUpModule } from '../src/sign-up.module.js';
import { SignUpService } from '../src/sign-up.service.js';
import type { WelcomeEmail } from '../src/welcome-email.processor.js';

expect.extend(queueMatchers);

const connection = {
  host: process.env.REDIS_HOST ?? '127.0.0.1',
  port: Number(process.env.REDIS_PORT ?? 6390),
};

const startApp = async () => {
  const send = vi.fn<Mailer['send']>().mockResolvedValue('msg-1');
  const harness = createTestHarness({ connection });
  const module = await Test.createTestingModule({
    imports: [BullModule.forRoot({ connection, prefix: harness.prefix }), SignUpModule],
  })
    .overrideProvider(MAILER)
    .useValue({ send })
    .compile();
  const app = await module.init();
  onTestFinished(async () => {
    await app.close();
    await harness.close();
  });
  return { app, send, emails: harness.createQueue<WelcomeEmail, string>('emails') };
};

it('sends the welcome email again after an outage', async () => {
  const { app, send, emails } = await startApp();
  send.mockRejectedValueOnce(new Error('SMTP down'));

  await app.get(SignUpService).signUp('ada@example.com');

  const job = await expectJobAdded(emails, 'welcome', { data: { to: 'ada@example.com' } });
  expect(await waitForJob(emails, job, { skipDelays: true })).toBe('msg-1');
  await expect(emails).toHaveStartedJob(job, 2);
});

it('gives up after three attempts', async () => {
  const { app, send, emails } = await startApp();
  send.mockRejectedValue(new Error('SMTP down'));

  await app.get(SignUpService).signUp('ada@example.com');

  const job = await expectJobAdded(emails, 'welcome');
  await expect(waitForJob(emails, job, { skipDelays: true })).rejects.toThrow('SMTP down');
  expect(send).toHaveBeenCalledTimes(3);
});
