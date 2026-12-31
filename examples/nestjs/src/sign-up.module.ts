import { BullModule } from '@nestjs/bullmq';
import { Module } from '@nestjs/common';
import { MAILER, type Mailer } from './mailer.js';
import { SignUpService } from './sign-up.service.js';
import { WelcomeEmailProcessor } from './welcome-email.processor.js';

const consoleMailer: Mailer = {
  send: (to) => Promise.resolve(`a welcome email for ${to}`),
};

@Module({
  imports: [BullModule.registerQueue({ name: 'emails' })],
  providers: [SignUpService, WelcomeEmailProcessor, { provide: MAILER, useValue: consoleMailer }],
})
export class SignUpModule {}
