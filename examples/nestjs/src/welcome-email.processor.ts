import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Inject } from '@nestjs/common';
import type { Job } from 'bullmq';
import { MAILER, type Mailer } from './mailer.js';

export interface WelcomeEmail {
  to: string;
}

@Processor('emails')
export class WelcomeEmailProcessor extends WorkerHost {
  constructor(@Inject(MAILER) private readonly mailer: Mailer) {
    super();
  }

  process(job: Job<WelcomeEmail, string>): Promise<string> {
    return this.mailer.send(job.data.to);
  }
}
