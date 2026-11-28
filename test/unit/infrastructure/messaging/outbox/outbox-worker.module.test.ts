import { describe, expect, it } from 'bun:test';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { SQSClient } from '@aws-sdk/client-sqs';

import { OutboxPublisherWorker } from '../../../../../src/application/workers/outbox/outbox-publisher-worker';
import { createOutboxWorkerOptions } from '../../../../../src/infrastructure/messaging/outbox/outbox-worker.module';
import { OutboxWorkerModule } from '../../../../../src/infrastructure/messaging/outbox/outbox-worker.module';
import { resolveSqsPublishTimeoutMs } from '../../../../../src/infrastructure/messaging/sqs/sqs-messaging.module';
import { MikroOrmInboxRepository } from '../../../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { MikroOrmOutboxRepository } from '../../../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { MikroOrmTransactionManager } from '../../../../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmWagerTransactionRepository } from '../../../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmWalletLedgerRepository } from '../../../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWalletRepository } from '../../../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';

describe('createOutboxWorkerOptions', () => {
  it('uses safe defaults and keeps the worker disabled when unspecified', () => {
    const keys = [
      'OUTBOX_WORKER_ENABLED',
      'OUTBOX_WORKER_POLL_INTERVAL_MS',
      'OUTBOX_WORKER_BATCH_SIZE',
      'OUTBOX_WORKER_LEASE_MARGIN_PER_MESSAGE_MS',
      'OUTBOX_WORKER_LEASE_DURATION_MS',
      'OUTBOX_WORKER_MAX_BACKOFF_MS',
      'OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS',
      'SQS_EVENTS_QUEUE_URL',
      'SQS_PUBLISH_TIMEOUT_MS',
    ];
    const originalValues = keys.map((key) => [key, process.env[key]] as const);

    try {
      for (const key of keys) delete process.env[key];

      const options = createOutboxWorkerOptions(new ConfigService({}));

      expect(options).toEqual({
        enabled: false,
        pollIntervalMs: 5_000,
        batchSize: 10,
        publishTimeoutMs: 10_000,
        leaseMarginPerMessageMs: 5_000,
        leaseDurationMs: 180_000,
        maxBackoffMs: 300_000,
        shutdownTimeoutMs: 20_000,
      });
    } finally {
      for (const [key, value] of originalValues) {
        if (value === undefined) {
          delete process.env[key];
        } else {
          process.env[key] = value;
        }
      }
    }
  });

  it('accepts explicit worker settings when an output queue is configured', () => {
    const options = createOutboxWorkerOptions(
      new ConfigService({
        OUTBOX_WORKER_ENABLED: 'true',
        OUTBOX_WORKER_POLL_INTERVAL_MS: '2500',
        OUTBOX_WORKER_BATCH_SIZE: '20',
        OUTBOX_WORKER_LEASE_DURATION_MS: '400000',
        OUTBOX_WORKER_MAX_BACKOFF_MS: '600000',
        OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS: '30000',
        SQS_EVENTS_QUEUE_URL: 'http://localhost:4566/events.fifo',
      }),
    );

    expect(options).toEqual({
      enabled: true,
      pollIntervalMs: 2_500,
      batchSize: 20,
      publishTimeoutMs: 10_000,
      leaseMarginPerMessageMs: 5_000,
      leaseDurationMs: 400_000,
      maxBackoffMs: 600_000,
      shutdownTimeoutMs: 30_000,
    });
  });

  it('rejects lease and shutdown budgets that cannot cover a claimed batch', () => {
    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_LEASE_DURATION_MS: '155000' }),
      ),
    ).toThrow('OUTBOX_WORKER_LEASE_DURATION_MS must exceed 155000 ms');

    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS: '19999' }),
      ),
    ).toThrow('OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS must be at least 20000 ms');
  });

  it('uses a bounded default publish timeout and rejects invalid values', () => {
    expect(resolveSqsPublishTimeoutMs(new ConfigService({}))).toBe(10_000);
    expect(() =>
      resolveSqsPublishTimeoutMs(
        new ConfigService({ SQS_PUBLISH_TIMEOUT_MS: '0' }),
      ),
    ).toThrow('SQS_PUBLISH_TIMEOUT_MS must be between 1 and 2147483647');
  });

  it('rejects an enabled worker without an event queue URL', () => {
    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({
          OUTBOX_WORKER_ENABLED: 'true',
          SQS_EVENTS_QUEUE_URL: '',
        }),
      ),
    ).toThrow('SQS_EVENTS_QUEUE_URL is required');
  });

  it('rejects invalid booleans and non-positive or excessive numeric settings', () => {
    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_ENABLED: 'yes' }),
      ),
    ).toThrow('OUTBOX_WORKER_ENABLED must be "true" or "false"');

    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_BATCH_SIZE: '0' }),
      ),
    ).toThrow('OUTBOX_WORKER_BATCH_SIZE must be between 1 and 100');

    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_POLL_INTERVAL_MS: '1.5' }),
      ),
    ).toThrow('OUTBOX_WORKER_POLL_INTERVAL_MS must be a positive integer');

    expect(() =>
      createOutboxWorkerOptions(
        new ConfigService({ OUTBOX_WORKER_LEASE_DURATION_MS: '2147483648' }),
      ),
    ).toThrow(
      'OUTBOX_WORKER_LEASE_DURATION_MS must be between 1 and 2147483647',
    );
  });

  it('resolves the worker through its NestJS module with the queue worker disabled', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const testingModule = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ ignoreEnvFile: true, isGlobal: true }),
        OutboxWorkerModule,
      ],
    })
      .overrideProvider(ConfigService)
      .useValue(new ConfigService({}))
      .overrideProvider(SQSClient)
      .useValue(client)
      .overrideProvider(MikroOrmInboxRepository)
      .useValue({})
      .overrideProvider(MikroOrmOutboxRepository)
      .useValue({})
      .overrideProvider(MikroOrmTransactionManager)
      .useValue({})
      .overrideProvider(MikroOrmWagerTransactionRepository)
      .useValue({})
      .overrideProvider(MikroOrmWalletLedgerRepository)
      .useValue({})
      .overrideProvider(MikroOrmWalletRepository)
      .useValue({})
      .compile();

    expect(testingModule.get(OutboxPublisherWorker)).toBeInstanceOf(
      OutboxPublisherWorker,
    );
    await testingModule.close();
    client.destroy();
  });

  it('initializes the NestJS worker with a valid enabled configuration', async () => {
    const client = new SQSClient({ region: 'us-east-1' });
    const testingModule = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ ignoreEnvFile: true, isGlobal: true }),
        OutboxWorkerModule,
      ],
    })
      .overrideProvider(ConfigService)
      .useValue(
        new ConfigService({
          OUTBOX_WORKER_ENABLED: 'true',
          SQS_EVENTS_QUEUE_URL: 'http://localhost:4566/events.fifo',
        }),
      )
      .overrideProvider(SQSClient)
      .useValue(client)
      .overrideProvider(MikroOrmInboxRepository)
      .useValue({})
      .overrideProvider(MikroOrmOutboxRepository)
      .useValue({})
      .overrideProvider(MikroOrmTransactionManager)
      .useValue({})
      .overrideProvider(MikroOrmWagerTransactionRepository)
      .useValue({})
      .overrideProvider(MikroOrmWalletLedgerRepository)
      .useValue({})
      .overrideProvider(MikroOrmWalletRepository)
      .useValue({})
      .compile();

    expect(testingModule.get(OutboxPublisherWorker)).toBeInstanceOf(
      OutboxPublisherWorker,
    );
    await testingModule.close();
    client.destroy();
  });
});
