import { UnrecoverableError, type Job, type JobsOptions, type Queue } from 'bullmq';

export interface Email {
  to: string;
  template: 'welcome' | 'order-confirmation' | 'daily-report';
}

export interface Delivery {
  messageId: string;
}

export interface Mailer {
  send: (email: Email) => Promise<Delivery>;
}

export type EmailQueue = Queue<Email, Delivery>;

export const EMAIL_OPTIONS: JobsOptions = {
  attempts: 4,
  backoff: { type: 'exponential', delay: 60_000 },
  removeOnComplete: true,
};

export const sendWelcomeEmail = async (queue: EmailQueue, to: string): Promise<void> => {
  await queue.add(
    'send',
    { to, template: 'welcome' },
    { ...EMAIL_OPTIONS, deduplication: { id: `welcome-${to}` } },
  );
};

export const createEmailProcessor =
  (mailer: Mailer) =>
  async (job: Job<Email, Delivery>): Promise<Delivery> => {
    if (!job.data.to.includes('@')) {
      throw new UnrecoverableError(`Invalid address: ${job.data.to}`);
    }
    await job.log(`Sending ${job.data.template} to ${job.data.to}`);
    return mailer.send(job.data);
  };
