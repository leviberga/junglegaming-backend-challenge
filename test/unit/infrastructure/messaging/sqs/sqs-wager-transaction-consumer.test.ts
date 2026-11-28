import { describe, expect, it, spyOn } from 'bun:test';
import {
  ChangeMessageVisibilityCommand,
  ReceiveMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { ConfigService } from '@nestjs/config';
import { ConsoleLogger } from '@nestjs/common';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { SqsWagerTransactionConsumer } from '../../../../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';
import { MetricsService } from '../../../../../src/observability/metrics.service';

const body = JSON.stringify({
  messageId: 'message',
  type: 'WagerTransactionRequested',
  occurredAt: '2026-01-01T00:00:00Z',
  data: {
    providerId: 'provider',
    externalTransactionId: 'tx',
    idempotencyKey: 'key',
    walletId: 'wallet',
    playerId: 'player',
    roundId: 'round',
    gameId: 'game',
    kind: 'BET',
    money: { amount: '1.00', currency: 'BRL' },
  },
});

function createConsumer(
  client: SQSClient,
  shutdownTimeoutMs = 5_000,
  metrics?: MetricsService,
): SqsWagerTransactionConsumer {
  return new SqsWagerTransactionConsumer(
    client,
    undefined,
    new ConfigService({
      SQS_CONSUMER_ENABLED: 'true',
      SQS_TRANSACTIONS_QUEUE_URL: 'http://localhost/queue.fifo',
      SQS_CONSUMER_MAX_BATCH_SIZE: '2',
      SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: String(shutdownTimeoutMs),
      SQS_CONSUMER_RETRY_BASE_MS: '1000',
      SQS_CONSUMER_RETRY_MAX_MS: '4000',
    }),
    metrics,
  );
}

describe('SQS wager consumer polling', () => {
  it('shares one receive cycle, bounds active work, and waits for received messages during shutdown', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    let releaseReceive!: () => void;
    let releaseVisibility!: () => void;
    let received!: () => void;
    let visibilityStarted!: () => void;
    const receiveGate = new Promise<void>((resolve) => {
      releaseReceive = resolve;
    });
    const visibilityGate = new Promise<void>((resolve) => {
      releaseVisibility = resolve;
    });
    const receiveSignal = new Promise<void>((resolve) => {
      received = resolve;
    });
    const visibilitySignal = new Promise<void>((resolve) => {
      visibilityStarted = resolve;
    });
    let active = 0;
    let maxActive = 0;
    let receiveCount = 0;
    const send = spyOn(client, 'send').mockImplementation(async (command) => {
      if (command instanceof ReceiveMessageCommand) {
        expect(command.input.MaxNumberOfMessages).toBe(1);
        receiveCount++;
        received();
        await receiveGate;
        const group = receiveCount === 1 ? 'a' : 'b';
        return {
          $metadata: {},
          Messages: [
            {
              Body: body,
              ReceiptHandle: group,
              Attributes: { MessageGroupId: group },
            },
          ],
        };
      }
      if (command instanceof ChangeMessageVisibilityCommand) {
        active++;
        maxActive = Math.max(maxActive, active);
        if (active === 2) visibilityStarted();
        await visibilityGate;
        active--;
        return { $metadata: {} };
      }
      throw new Error('Unexpected SQS command');
    });
    try {
      const consumer = createConsumer(client);
      const first = consumer.runOnce();
      await receiveSignal;
      const second = consumer.runOnce();
      expect(second).toBe(first);
      releaseReceive();
      await visibilitySignal;
      expect(consumer.runOnce()).toBe(first);
      let stopped = false;
      const shutdown = consumer.beforeApplicationShutdown().then(() => {
        stopped = true;
      });
      expect(stopped).toBe(false);
      expect(maxActive).toBe(2);
      expect(
        send.mock.calls.filter(
          ([command]) => command instanceof ReceiveMessageCommand,
        ),
      ).toHaveLength(2);
      expect(await consumer.runOnce()).toBe(0);
      releaseVisibility();
      expect(await first).toBe(2);
      await shutdown;
      expect(stopped).toBe(true);
    } finally {
      releaseReceive();
      releaseVisibility();
      client.destroy();
    }
  });

  it('backs off exponentially by receive count', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const logs = spyOn(ConsoleLogger.prototype, 'warn');
    let count = 0;
    const delays: number[] = [];
    const send = spyOn(client, 'send').mockImplementation(async (command) => {
      if (command instanceof ReceiveMessageCommand) {
        if (command.input.WaitTimeSeconds === 0)
          return { $metadata: {}, Messages: [] };
        count++;
        return {
          $metadata: {},
          Messages: [
            {
              Body: body,
              ReceiptHandle: 'first',
              Attributes: {
                MessageGroupId: 'group',
                ApproximateReceiveCount: String(count),
              },
            },
          ],
        };
      }
      if (command instanceof ChangeMessageVisibilityCommand) {
        expect(command.input.ReceiptHandle).toBe('first');
        delays.push(command.input.VisibilityTimeout ?? 0);
        return { $metadata: {} };
      }
      throw new Error('Unexpected SQS command');
    });
    try {
      const metrics = new MetricsService();
      const consumer = createConsumer(client, 5_000, metrics);
      for (let i = 0; i < 4; i++) await consumer.runOnce();
      expect(delays).toEqual([1, 2, 4, 4]);
      expect(metrics.snapshot().retries).toBe(4);
      expect(metrics.snapshot().processingLatency.count).toBe(4);
      expect(logs).toHaveBeenCalledWith(
        expect.objectContaining({
          event: 'wager-consumer.transient_retry',
          correlationId: 'message',
          messageId: 'message',
          walletId: 'wallet',
          providerId: 'provider',
        }),
      );
      expect(JSON.stringify(logs.mock.calls)).not.toContain('1.00');
      expect(
        send.mock.calls.filter(
          ([command]) => command instanceof ChangeMessageVisibilityCommand,
        ),
      ).toHaveLength(4);
    } finally {
      logs.mockRestore();
      client.destroy();
    }
  });

  it('finishes a message received during shutdown without starting another receive', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    let release!: () => void;
    let started!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const signal = new Promise<void>((resolve) => {
      started = resolve;
    });
    const send = spyOn(client, 'send').mockImplementation(async (command) => {
      if (!(command instanceof ReceiveMessageCommand))
        throw new Error('Unexpected SQS command');
      started();
      await gate;
      return { $metadata: {}, Messages: [{ ReceiptHandle: 'a', Body: '{' }] };
    });
    try {
      const consumer = createConsumer(client);
      const cycle = consumer.runOnce();
      await signal;
      const shutdown = consumer.beforeApplicationShutdown();
      release();
      expect(await cycle).toBe(1);
      await shutdown;
      expect(send).toHaveBeenCalledTimes(1);
    } finally {
      release();
      client.destroy();
    }
  });

  it('aborts an in-flight SQS HTTP receive on shutdown and starts no further cycles', async () => {
    let requestReceived!: () => void;
    let connectionClosed!: () => void;
    const requestStarted = new Promise<void>((resolve) => {
      requestReceived = resolve;
    });
    const closed = new Promise<void>((resolve) => {
      connectionClosed = resolve;
    });
    const server = createServer((_request, response) => {
      requestReceived();
      response.on('close', connectionClosed);
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    if (!address || typeof address === 'string')
      throw new Error('Expected TCP server');
    const client = new SQSClient({
      endpoint: `http://127.0.0.1:${address.port}`,
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      maxAttempts: 1,
    });
    try {
      const consumer = createConsumer(client);
      const errors = spyOn(consumer['logger'], 'error');
      consumer.onModuleInit();
      const cycle = consumer.runOnce();
      await requestStarted;
      const shutdown = consumer.beforeApplicationShutdown();
      expect(await cycle).toBe(0);
      await shutdown;
      await closed;
      expect(errors).not.toHaveBeenCalled();
      expect(await consumer.runOnce()).toBe(0);
      consumer.onModuleInit();
      expect(await consumer.runOnce()).toBe(0);
    } finally {
      client.destroy();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    }
  });

  it('reports a real SQS failure even when shutdown starts while receive is pending', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    let fail!: (error: Error) => void;
    let started!: () => void;
    const signal = new Promise<void>((resolve) => {
      started = resolve;
    });
    spyOn(client, 'send').mockImplementation(() => {
      started();
      return new Promise((_resolve, reject) => {
        fail = reject;
      });
    });
    try {
      const consumer = createConsumer(client);
      const errors = spyOn(consumer['logger'], 'error');
      consumer.onModuleInit();
      await signal;
      const shutdown = consumer.beforeApplicationShutdown();
      fail(new Error('SQS connection failed'));
      await shutdown;
      expect(errors).toHaveBeenCalledWith({
        event: 'wager-consumer.poll_failed',
        errorType: 'Error',
      });
    } finally {
      client.destroy();
    }
  });

  it('terminates the process on timeout before Nest closes dependencies under active work', async () => {
    const script = `
      import { Test } from '@nestjs/testing';
      import { ConfigService } from '@nestjs/config';
      import { ReceiveMessageCommand, ChangeMessageVisibilityCommand } from '@aws-sdk/client-sqs';
      import { SqsWagerTransactionConsumer } from './src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer.ts';
      let start;
      const active = new Promise(resolve => { start = resolve; });
      let receives = 0;
      const client = {
        async send(command) {
          if (command instanceof ReceiveMessageCommand) {
            receives++;
            return { Messages: receives === 1 ? [{ Body: ${JSON.stringify(body)}, ReceiptHandle: 'a' }] : [] };
          }
          if (command instanceof ChangeMessageVisibilityCommand) {
            console.log('PROCESSING_ACTIVE');
            start();
            return new Promise(() => {});
          }
          throw new Error('Unexpected command');
        },
      };
      const consumer = new SqsWagerTransactionConsumer(client, undefined, new ConfigService({
        SQS_CONSUMER_ENABLED: 'true', SQS_TRANSACTIONS_QUEUE_URL: 'http://localhost/queue.fifo',
        SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '50', SQS_CONSUMER_MAX_BATCH_SIZE: '2',
      }));
      const module = await Test.createTestingModule({ providers: [
        { provide: SqsWagerTransactionConsumer, useValue: consumer },
        { provide: 'dependency', useValue: { onApplicationShutdown() { console.log('DEPENDENCY_CLOSED'); } } },
      ] }).compile();
      await module.init();
      await active;
      await module.close();
      console.log('SHUTDOWN_RETURNED');
    `;
    const child = Bun.spawn([process.execPath, '-e', script], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [exitCode, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    expect(exitCode).toBe(1);
    expect(stdout + stderr).toContain('PROCESSING_ACTIVE');
    expect(stdout + stderr).toContain('wager-consumer.shutdown_timeout');
    expect(stdout + stderr).not.toContain('DEPENDENCY_CLOSED');
    expect(stdout + stderr).not.toContain('SHUTDOWN_RETURNED');
  }, 10_000);
});
