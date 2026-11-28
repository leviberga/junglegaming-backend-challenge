import { Inject, Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';

import type { IntegrationEventPublisher } from '../../../application/ports/messaging/integration-event-publisher';
import { OutboxMessage } from '../../../domain/messaging/outbox-message';

@Injectable()
export class SqsIntegrationEventPublisher implements IntegrationEventPublisher {
  constructor(
    @Inject(SQSClient)
    private readonly client: SQSClient,
    private readonly configService: ConfigService,
  ) {}

  async publish(message: OutboxMessage): Promise<void> {
    const queueUrl = this.configService
      .get<string>('SQS_EVENTS_QUEUE_URL')
      ?.trim();

    if (!queueUrl) {
      throw new Error(
        'SQS_EVENTS_QUEUE_URL must be configured to publish integration events',
      );
    }

    await this.client.send(
      new SendMessageCommand({
        QueueUrl: queueUrl,
        MessageBody: JSON.stringify(message.payload),
        MessageGroupId: message.aggregateId,
        MessageDeduplicationId: message.eventId,
      }),
    );
  }
}
