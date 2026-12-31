import type { EmailQueue } from './emails.js';

export const REPORT_SCHEDULER = 'daily-report';

export const scheduleDailyReport = async (queue: EmailQueue, to: string): Promise<void> => {
  await queue.upsertJobScheduler(
    REPORT_SCHEDULER,
    { pattern: '0 7 * * 1-5', tz: 'Europe/Warsaw' },
    { name: 'send', data: { to, template: 'daily-report' } },
  );
};
