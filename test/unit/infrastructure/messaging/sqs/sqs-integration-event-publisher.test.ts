import { ConfigModule, ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';
import { describe, expect, it, spyOn } from 'bun:test';
import { randomUUID } from 'node:crypto';

import { INTEGRATION_EVENT_PUBLISHER } from '../../../../../src/application/ports/messaging/integration-event-publisher';
import type { JsonObject } from '../../../../../src/domain/messaging/json-object';
import { OutboxMessage } from '../../../../../src/domain/messaging/outbox-message';
import { SqsIntegrationEventPublisher } from '../../../../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
import { SqsMessagingModule } from '../../../../../src/infrastructure/messaging/sqs/sqs-messaging.module';

const queueUrl = 'http://localhost:4566/000000000000/wager-events.fifo';
const aggregateId = randomUUID();
const eventEnvelope = {
  eventId: randomUUID(),
  eventType: 'WalletBalanceChanged',
  aggregateId,
  correlationId: randomUUID(),
  occurredAt: '2026-11-27T18:00:00.000Z',
  version: 1,
  data: {
    walletId: aggregateId,
    transactionId: randomUUID(),
    direction: 'CREDIT',
    money: { amount: '25.00', currency: 'BRL' },
    balanceBefore: { amount: '0.00', currency: 'BRL' },
    balanceAfter: { amount: '25.00', currency: 'BRL' },
    walletVersion: 2,
  },
} satisfies JsonObject;
const eventEnvelopeWithCausation = {
  ...eventEnvelope,
  causationId: randomUUID(),
} satisfies JsonObject;

describe('SqsIntegrationEventPublisher', () => {
  it('sends the persisted envelope and FIFO identifiers to the configured queue', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const send = spyOn(client, 'send').mockResolvedValue({
      $metadata: { httpStatusCode: 200 },
      MessageId: 'sqs-message-id',
    });
    const message = createOutboxMessage(eventEnvelopeWithCausation);
    const publisher = createPublisher(client, queueUrl);
    const originalPayload = JSON.stringify(message.payload);
    const originalNextAttemptAt = message.nextAttemptAt;

    await publisher.publish(message);

    expect(send).toHaveBeenCalledTimes(1);
    const command = send.mock.calls[0]?.[0];
    expect(command).toBeInstanceOf(SendMessageCommand);
    if (!(command instanceof SendMessageCommand)) {
      throw new Error('Expected the publisher to send a SendMessageCommand');
    }

    expect(command.input).toEqual({
      QueueUrl: queueUrl,
      MessageBody: JSON.stringify(eventEnvelopeWithCausation),
      MessageGroupId: aggregateId,
      MessageDeduplicationId: eventEnvelopeWithCausation.eventId,
    });
    expect(JSON.stringify(message.payload)).toBe(originalPayload);
    expect(message.attempts).toBe(0);
    expect(message.nextAttemptAt).toEqual(originalNextAttemptAt);
    expect(message.publishedAt).toBeUndefined();
    client.destroy();
  });

  it('preserves an absent optional causationId without adding envelope fields', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const send = spyOn(client, 'send').mockResolvedValue({
      $metadata: { httpStatusCode: 200 },
      MessageId: 'sqs-message-id',
    });
    const message = createOutboxMessage(eventEnvelope);

    await createPublisher(client, queueUrl).publish(message);

    const command = send.mock.calls[0]?.[0];
    expect(command).toBeInstanceOf(SendMessageCommand);
    if (!(command instanceof SendMessageCommand)) {
      throw new Error('Expected the publisher to send a SendMessageCommand');
    }

    expect(command.input.MessageBody).toBe(JSON.stringify(eventEnvelope));
    expect(JSON.parse(command.input.MessageBody ?? '{}')).not.toHaveProperty(
      'causationId',
    );
    client.destroy();
  });

  it('propagates SDK failures and leaves the Outbox message unchanged', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const sdkError = new Error('SQS is unavailable');
    const send = spyOn(client, 'send').mockRejectedValue(sdkError);
    const message = createOutboxMessage(eventEnvelope);
    const originalPayload = JSON.stringify(message.payload);
    const originalNextAttemptAt = message.nextAttemptAt;

    const error = await captureRejection(
      createPublisher(client, queueUrl).publish(message),
    );

    expect(error).toBe(sdkError);
    expect(send).toHaveBeenCalledTimes(1);
    expect(JSON.stringify(message.payload)).toBe(originalPayload);
    expect(message.attempts).toBe(0);
    expect(message.nextAttemptAt).toEqual(originalNextAttemptAt);
    expect(message.publishedAt).toBeUndefined();
    client.destroy();
  });

  it('fails clearly without a configured event queue URL', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const send = spyOn(client, 'send');
    const error = await captureRejection(
      createPublisher(client, undefined).publish(
        createOutboxMessage(eventEnvelope),
      ),
    );

    expect(error).toBeInstanceOf(Error);
    if (!(error instanceof Error)) {
      throw new Error('Expected missing queue configuration to reject');
    }
    expect(error.message).toContain('SQS_EVENTS_QUEUE_URL');
    expect(send).not.toHaveBeenCalled();
    client.destroy();
  });

  it('initializes the messaging module without AWS credentials or queue configuration', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ ignoreEnvFile: true, isGlobal: true }),
        SqsMessagingModule,
      ],
    })
      .overrideProvider(ConfigService)
      .useValue(new ConfigService({}))
      .compile();

    expect(testingModule.get(INTEGRATION_EVENT_PUBLISHER)).toBeInstanceOf(
      SqsIntegrationEventPublisher,
    );
    await testingModule.close();
  });

  it('applies the configured AWS region and optional LocalStack endpoint', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ ignoreEnvFile: true, isGlobal: true }),
        SqsMessagingModule,
      ],
    })
      .overrideProvider(ConfigService)
      .useValue(
        new ConfigService({
          AWS_REGION: 'sa-east-1',
          SQS_ENDPOINT_URL: 'http://localstack:4566',
        }),
      )
      .compile();
    const client = testingModule.get(SQSClient);

    expect(await client.config.region()).toBe('sa-east-1');
    expect(await client.config.endpoint()).toMatchObject({
      protocol: 'http:',
      hostname: 'localstack',
      port: 4566,
    });
    await testingModule.close();
  });
});

function createPublisher(
  client: SQSClient,
  configuredQueueUrl: string | undefined,
): SqsIntegrationEventPublisher {
  const config: Record<string, string> = {};
  if (configuredQueueUrl !== undefined) {
    config.SQS_EVENTS_QUEUE_URL = configuredQueueUrl;
  }

  return new SqsIntegrationEventPublisher(
    client,
    new ConfigService(config),
  );
}

function createOutboxMessage(payload: JsonObject): OutboxMessage {
  const { eventId, eventType, version, aggregateId, occurredAt } = payload;
  if (
    typeof eventId !== 'string' ||
    typeof eventType !== 'string' ||
    typeof version !== 'number' ||
    typeof aggregateId !== 'string' ||
    typeof occurredAt !== 'string'
  ) {
    throw new Error('Test event envelope is missing a required field');
  }

  return OutboxMessage.enqueue({
    id: randomUUID(),
    eventId,
    eventType,
    eventVersion: version,
    aggregateType: 'Wallet',
    aggregateId,
    payload,
    occurredAt: new Date(occurredAt),
    createdAt: new Date('2026-11-27T18:00:00.000Z'),
  });
}

async function captureRejection(operation: Promise<unknown>): Promise<unknown> {
  try {
    await operation;
  } catch (error) {
    return error;
  }

  throw new Error('Expected operation to reject');
}
