import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { SQSClient } from '@aws-sdk/client-sqs';

import { INTEGRATION_EVENT_PUBLISHER } from '../../../application/ports/messaging/integration-event-publisher';
import { TIMEOUT_SCHEDULER } from '../../../application/ports/scheduling/timeout-scheduler';
import type { TimeoutScheduler } from '../../../application/ports/scheduling/timeout-scheduler';
import {
  SQS_PUBLISH_TIMEOUT_MS,
  SqsIntegrationEventPublisher,
} from './sqs-integration-event-publisher';
import { SqsWagerTransactionConsumer } from './sqs-wager-transaction-consumer';

export { SQS_PUBLISH_TIMEOUT_MS } from './sqs-integration-event-publisher';

const DEFAULT_SQS_PUBLISH_TIMEOUT_MS = 10_000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: SQS_PUBLISH_TIMEOUT_MS,
      inject: [ConfigService],
      useFactory: resolveSqsPublishTimeoutMs,
    },
    {
      provide: TIMEOUT_SCHEDULER,
      useValue: createNativeTimeoutScheduler(),
    },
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
          maxAttempts: 1,
        });
      },
    },
    {
      provide: INTEGRATION_EVENT_PUBLISHER,
      useClass: SqsIntegrationEventPublisher,
    },
    SqsWagerTransactionConsumer,
  ],
  exports: [
    SQSClient,
    INTEGRATION_EVENT_PUBLISHER,
    SQS_PUBLISH_TIMEOUT_MS,
    TIMEOUT_SCHEDULER,
  ],
})
export class SqsMessagingModule {}

export function resolveSqsPublishTimeoutMs(
  configService: ConfigService,
): number {
  const value = configService.get<string>('SQS_PUBLISH_TIMEOUT_MS');
  if (value === undefined) {
    return DEFAULT_SQS_PUBLISH_TIMEOUT_MS;
  }

  const normalized = value.trim();
  if (!/^\d+$/.test(normalized)) {
    throw new Error('SQS_PUBLISH_TIMEOUT_MS must be a positive integer');
  }

  const parsed = Number(normalized);
  if (
    !Number.isSafeInteger(parsed) ||
    parsed < 1 ||
    parsed > MAX_TIMER_DELAY_MS
  ) {
    throw new Error(
      `SQS_PUBLISH_TIMEOUT_MS must be between 1 and ${MAX_TIMER_DELAY_MS}`,
    );
  }

  return parsed;
}

function createNativeTimeoutScheduler(): TimeoutScheduler {
  return {
    schedule(callback, delayMs) {
      const timeout = setTimeout(callback, delayMs);
      return {
        cancel: () => clearTimeout(timeout),
      };
    },
  };
}
