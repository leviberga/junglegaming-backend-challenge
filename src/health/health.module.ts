import { Module } from '@nestjs/common';
import { HealthService } from './health.service';
import { HealthController } from './health.controller';
import { SqsMessagingModule } from '../infrastructure/messaging/sqs/sqs-messaging.module';
import { ConfigModule } from '@nestjs/config';

@Module({
  imports: [ConfigModule, SqsMessagingModule],
  providers: [HealthService],
  controllers: [HealthController],
})
export class HealthModule {}
