import { ConfigModule, ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';
import { describe, expect, it, spyOn } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';

import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../../../../src/application/ports/scheduling/timeout-scheduler';
import { INTEGRATION_EVENT_PUBLISHER } from '../../../../../src/application/ports/messaging/integration-event-publisher';
import type { JsonObject } from '../../../../../src/domain/messaging/json-object';
import { OutboxMessage } from '../../../../../src/domain/messaging/outbox-message';
import {
  SqsIntegrationEventPublisher,
  SqsPublishTimeoutError,
} from '../../../../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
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
    const send = spyOn(client, 'send').mockImplementation(async () => ({
      $metadata: { httpStatusCode: 200 },
      MessageId: 'sqs-message-id',
    }));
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
    const send = spyOn(client, 'send').mockImplementation(async () => ({
      $metadata: { httpStatusCode: 200 },
      MessageId: 'sqs-message-id',
    }));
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
    const send = spyOn(client, 'send').mockImplementation(async () => {
      throw sdkError;
    });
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

  it('aborts the SDK HTTP request when the configured publication timeout expires', async () => {
    let requestReceived!: () => void;
    let socketClosed!: () => void;
    const requestReceivedPromise = new Promise<void>((resolve) => {
      requestReceived = resolve;
    });
    const socketClosedPromise = new Promise<void>((resolve) => {
      socketClosed = resolve;
    });
    const server = createServer((request) => {
      request.socket.once('close', socketClosed);
      request.resume();
      requestReceived();
    });
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    });

    const address = server.address();
    if (!address || typeof address === 'string') {
      throw new Error('Expected the local test server to have a TCP address');
    }

    const localQueueUrl = `http://127.0.0.1:${address.port}/000000000000/wager-events.fifo`;
    const client = new SQSClient({
      region: 'us-east-1',
      endpoint: `http://127.0.0.1:${address.port}`,
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      maxAttempts: 1,
    });
    const timeoutScheduler = new ManualTimeoutScheduler();
    const publisher = createPublisher(
      client,
      localQueueUrl,
      1_000,
      timeoutScheduler,
    );

    try {
      const publishOutcome = captureRejection(
        publisher.publish(createOutboxMessage(eventEnvelope)),
      );
      await withTimeout(
        requestReceivedPromise,
        1_000,
        'The SDK did not open the local HTTP request',
      );
      timeoutScheduler.fire();

      const error = await publishOutcome;
      expect(error).toBeInstanceOf(SqsPublishTimeoutError);
      if (!(error instanceof SqsPublishTimeoutError)) {
        throw new Error('Expected an identifiable SQS publication timeout');
      }
      expect(error.timeoutMs).toBe(1_000);

      await withTimeout(
        socketClosedPromise,
        1_000,
        'The SDK did not close the aborted HTTP connection',
      );
    } finally {
      timeoutScheduler.fire();
      client.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('rejects at the deadline even if client.send does not settle immediately', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const timeoutScheduler = new ManualTimeoutScheduler();
    let requestSignal: Pick<AbortSignal, 'aborted'> | undefined;
    const send = spyOn(client, 'send').mockImplementation(
      (_command, options) => {
        if (typeof options === 'function') {
          throw new Error('Expected SDK request options, not a callback');
        }
        requestSignal = options?.abortSignal;
        return new Promise(() => {});
      },
    );
    const publisher = createPublisher(
      client,
      queueUrl,
      1_000,
      timeoutScheduler,
    );
    const publishOutcome = captureRejection(
      publisher.publish(createOutboxMessage(eventEnvelope)),
    );

    timeoutScheduler.fire();
    const error = await publishOutcome;

    expect(error).toBeInstanceOf(SqsPublishTimeoutError);
    expect(requestSignal?.aborted).toBe(true);
    expect(send).toHaveBeenCalledTimes(1);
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
    const endpoint = client.config.endpoint;
    if (!endpoint) throw new Error('Expected the configured SQS endpoint');
    expect(await endpoint()).toMatchObject({
      protocol: 'http:',
      hostname: 'localstack',
      port: 4566,
    });
    expect(await client.config.maxAttempts()).toBe(1);
    await testingModule.close();
  });
});

function createPublisher(
  client: SQSClient,
  configuredQueueUrl: string | undefined,
  timeoutMs = 10_000,
  timeoutScheduler: TimeoutScheduler = new ManualTimeoutScheduler(),
): SqsIntegrationEventPublisher {
  const config: Record<string, string> = {
    SQS_EVENTS_QUEUE_URL: '',
  };
  if (configuredQueueUrl !== undefined) {
    config.SQS_EVENTS_QUEUE_URL = configuredQueueUrl;
  }

  return new SqsIntegrationEventPublisher(
    client,
    new ConfigService(config),
    timeoutMs,
    timeoutScheduler,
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

class ManualTimeoutScheduler implements TimeoutScheduler {
  private task?: {
    callback: () => void;
    cancelled: boolean;
    fired: boolean;
  };

  schedule(callback: () => void, _delayMs: number): ScheduledTimeout {
    const task = { callback, cancelled: false, fired: false };
    this.task = task;
    return {
      cancel() {
        task.cancelled = true;
      },
    };
  }

  fire(): void {
    const task = this.task;
    if (!task || task.cancelled || task.fired) {
      return;
    }

    task.fired = true;
    task.callback();
  }
}

async function withTimeout<T>(
  operation: Promise<T>,
  timeoutMs: number,
  message: string,
): Promise<T> {
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<never>((_resolve, reject) => {
        timeout = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timeout) {
      clearTimeout(timeout);
    }
  }
}
