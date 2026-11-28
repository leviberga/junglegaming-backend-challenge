import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';

import { OutboxPublisherWorker } from '../../../application/workers/outbox/outbox-publisher-worker';
import { OutboxWorkerScheduler } from '../../../application/workers/outbox/outbox-worker-scheduler';
import {
  OUTBOX_WORKER_CLOCK,
  OUTBOX_WORKER_OPTIONS,
} from '../../../application/workers/outbox/outbox-worker.options';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from '../../../application/workers/outbox/outbox-worker.options';
import { MikroOrmPersistenceModule } from '../../persistence/mikro-orm/mikro-orm-persistence.module';
import { SqsMessagingModule } from '../sqs/sqs-messaging.module';
import {
  resolveSqsPublishTimeoutMs,
  SQS_PUBLISH_TIMEOUT_MS,
} from '../sqs/sqs-messaging.module';

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const MAX_BATCH_SIZE = 100;
const DEFAULT_LEASE_MARGIN_PER_MESSAGE_MS = 5_000;

@Module({
  imports: [ConfigModule, MikroOrmPersistenceModule, SqsMessagingModule],
  providers: [
    {
      provide: OUTBOX_WORKER_OPTIONS,
      inject: [ConfigService, SQS_PUBLISH_TIMEOUT_MS],
      useFactory: createOutboxWorkerOptions,
    },
    {
      provide: OUTBOX_WORKER_CLOCK,
      useValue: { now: () => new Date() } satisfies OutboxWorkerClock,
    },
    OutboxPublisherWorker,
    OutboxWorkerScheduler,
  ],
  exports: [OutboxPublisherWorker],
})
export class OutboxWorkerModule {}

export function createOutboxWorkerOptions(
  configService: ConfigService,
  publishTimeoutMs = resolveSqsPublishTimeoutMs(configService),
): OutboxWorkerOptions {
  const enabled = readBoolean(configService, 'OUTBOX_WORKER_ENABLED', false);
  const leaseMarginPerMessageMs = readPositiveInteger(
    configService,
    'OUTBOX_WORKER_LEASE_MARGIN_PER_MESSAGE_MS',
    DEFAULT_LEASE_MARGIN_PER_MESSAGE_MS,
    MAX_TIMER_DELAY_MS,
  );
  const minimumShutdownTimeoutMs =
    publishTimeoutMs + 2 * leaseMarginPerMessageMs;
  const options: OutboxWorkerOptions = {
    enabled,
    pollIntervalMs: readPositiveInteger(
      configService,
      'OUTBOX_WORKER_POLL_INTERVAL_MS',
      5_000,
      MAX_TIMER_DELAY_MS,
    ),
    batchSize: readPositiveInteger(
      configService,
      'OUTBOX_WORKER_BATCH_SIZE',
      10,
      MAX_BATCH_SIZE,
    ),
    publishTimeoutMs,
    leaseMarginPerMessageMs,
    leaseDurationMs: readPositiveInteger(
      configService,
      'OUTBOX_WORKER_LEASE_DURATION_MS',
      180_000,
      MAX_TIMER_DELAY_MS,
    ),
    maxBackoffMs: readPositiveInteger(
      configService,
      'OUTBOX_WORKER_MAX_BACKOFF_MS',
      300_000,
      MAX_TIMER_DELAY_MS,
    ),
    shutdownTimeoutMs: readPositiveInteger(
      configService,
      'OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS',
      minimumShutdownTimeoutMs,
      MAX_TIMER_DELAY_MS,
    ),
  };

  const requiredLeaseMs =
    options.batchSize * (publishTimeoutMs + leaseMarginPerMessageMs) +
    leaseMarginPerMessageMs;
  if (
    !Number.isSafeInteger(requiredLeaseMs) ||
    options.leaseDurationMs <= requiredLeaseMs
  ) {
    throw new Error(
      `OUTBOX_WORKER_LEASE_DURATION_MS must exceed ${requiredLeaseMs} ms for the configured batch, publish timeout, and per-message margin`,
    );
  }

  if (options.shutdownTimeoutMs < minimumShutdownTimeoutMs) {
    throw new Error(
      `OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS must be at least ${minimumShutdownTimeoutMs} ms to cover an active publish and its database transition`,
    );
  }

  if (enabled && !configService.get<string>('SQS_EVENTS_QUEUE_URL')?.trim()) {
    throw new Error(
      'SQS_EVENTS_QUEUE_URL is required when OUTBOX_WORKER_ENABLED is true',
    );
  }

  return options;
}

function readBoolean(
  configService: ConfigService,
  key: string,
  fallback: boolean,
): boolean {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }

  switch (value.trim().toLowerCase()) {
    case 'true':
      return true;
    case 'false':
      return false;
    default:
      throw new Error(`${key} must be "true" or "false"`);
  }
}

function readPositiveInteger(
  configService: ConfigService,
  key: string,
  fallback: number,
  maximum: number,
): number {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }

  const normalized = value.trim();
  if (!/^\d+$/.test(normalized)) {
    throw new Error(`${key} must be a positive integer`);
  }

  const parsed = Number(normalized);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > maximum) {
    throw new Error(`${key} must be between 1 and ${maximum}`);
  }

  return parsed;
}
