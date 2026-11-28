import { Global, Module } from '@nestjs/common';
import { SqsMessagingModule } from '../infrastructure/messaging/sqs/sqs-messaging.module';
import { MetricsController } from './metrics.controller';
import { MetricsService } from './metrics.service';
import { ConfigModule } from '@nestjs/config';

@Global()
@Module({
  imports: [ConfigModule, SqsMessagingModule],
  providers: [MetricsService],
  controllers: [MetricsController],
  exports: [MetricsService],
})
export class MetricsModule {}
