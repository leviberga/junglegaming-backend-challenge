import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { SQSClient } from '@aws-sdk/client-sqs';

import { INTEGRATION_EVENT_PUBLISHER } from '../../../application/ports/messaging/integration-event-publisher';
import { SqsIntegrationEventPublisher } from './sqs-integration-event-publisher';

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: SQSClient,
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => {
        const region =
          configService.get<string>('AWS_REGION')?.trim() ||
          configService.get<string>('AWS_DEFAULT_REGION')?.trim();
        const endpoint = configService.get<string>('SQS_ENDPOINT_URL')?.trim();

        return new SQSClient({
          ...(region ? { region } : {}),
          ...(endpoint ? { endpoint } : {}),
        });
      },
    },
    {
      provide: INTEGRATION_EVENT_PUBLISHER,
      useClass: SqsIntegrationEventPublisher,
    },
  ],
  exports: [INTEGRATION_EVENT_PUBLISHER],
})
export class SqsMessagingModule {}
