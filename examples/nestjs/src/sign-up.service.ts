import { InjectQueue } from '@nestjs/bullmq';
import { Injectable } from '@nestjs/common';
import type { Queue } from 'bullmq';
import type { WelcomeEmail } from './welcome-email.processor.js';

@Injectable()
export class SignUpService {
  constructor(@InjectQueue('emails') private readonly emails: Queue<WelcomeEmail, string>) {}

  async signUp(email: string): Promise<void> {
    await this.emails.add(
      'welcome',
      { to: email },
      { attempts: 3, backoff: { type: 'exponential', delay: 60_000 } },
    );
  }
}
