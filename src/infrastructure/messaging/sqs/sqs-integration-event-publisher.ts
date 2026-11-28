import { Inject, Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';

import type { IntegrationEventPublisher } from '../../../application/ports/messaging/integration-event-publisher';
import type { IntegrationEventPublishOptions } from '../../../application/ports/messaging/integration-event-publisher';
import { TIMEOUT_SCHEDULER } from '../../../application/ports/scheduling/timeout-scheduler';
import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../../application/ports/scheduling/timeout-scheduler';
import { OutboxMessage } from '../../../domain/messaging/outbox-message';

export const SQS_PUBLISH_TIMEOUT_MS = Symbol('SQS_PUBLISH_TIMEOUT_MS');

export class SqsPublishTimeoutError extends Error {
  constructor(
    readonly timeoutMs: number,
    options?: ErrorOptions,
  ) {
    super(`SQS publish exceeded the ${timeoutMs} ms timeout`, options);
    this.name = 'SqsPublishTimeoutError';
  }
}

@Injectable()
export class SqsIntegrationEventPublisher implements IntegrationEventPublisher {
  constructor(
    @Inject(SQSClient)
    private readonly client: SQSClient,
    private readonly configService: ConfigService,
    @Inject(SQS_PUBLISH_TIMEOUT_MS)
    private readonly timeoutMs: number,
    @Inject(TIMEOUT_SCHEDULER)
    private readonly timeoutScheduler: TimeoutScheduler,
  ) {}

  async publish(
    message: OutboxMessage,
    options: IntegrationEventPublishOptions = {},
  ): Promise<void> {
    const queueUrl = this.configService
      .get<string>('SQS_EVENTS_QUEUE_URL')
      ?.trim();

    if (!queueUrl) {
      throw new Error(
        'SQS_EVENTS_QUEUE_URL must be configured to publish integration events',
      );
    }

    const abortController = new AbortController();
    let timedOut = false;
    let timeout: ScheduledTimeout | undefined;
    let onCallerAbort: (() => void) | undefined;
    let rejectTimeout!: (error: SqsPublishTimeoutError) => void;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      rejectTimeout = reject;
    });
    let rejectCallerAbort!: (reason: unknown) => void;
    const callerAbortPromise = new Promise<never>((_resolve, reject) => {
      rejectCallerAbort = reject;
    });

    try {
      timeout = this.timeoutScheduler.schedule(() => {
        timedOut = true;
        const error = new SqsPublishTimeoutError(this.timeoutMs);
        abortController.abort(error);
        rejectTimeout(error);
      }, this.timeoutMs);

      if (options.signal) {
        onCallerAbort = () => {
          const reason =
            options.signal?.reason ??
            new Error('SQS publication was cancelled by the caller');
          abortController.abort(reason);
          rejectCallerAbort(reason);
        };
        if (options.signal.aborted) {
          onCallerAbort();
        } else {
          options.signal.addEventListener('abort', onCallerAbort, {
            once: true,
          });
        }
      }

      const send = this.client
        .send(
          new SendMessageCommand({
            QueueUrl: queueUrl,
            MessageBody: JSON.stringify(message.payload),
            MessageGroupId: message.aggregateId,
            MessageDeduplicationId: message.eventId,
          }),
          { abortSignal: abortController.signal },
        )
        .then(() => undefined);
      await Promise.race([
        send,
        timeoutPromise,
        ...(options.signal ? [callerAbortPromise] : []),
      ]);
    } catch (error) {
      if (timedOut) {
        if (
          error instanceof SqsPublishTimeoutError &&
          error.timeoutMs === this.timeoutMs
        ) {
          throw error;
        }
        throw new SqsPublishTimeoutError(this.timeoutMs, { cause: error });
      }
      throw error;
    } finally {
      timeout?.cancel();
      if (options.signal && onCallerAbort) {
        options.signal.removeEventListener('abort', onCallerAbort);
      }
    }
  }
}
