import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { ConfigService } from '@nestjs/config';
import { randomUUID } from 'node:crypto';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';

import { persistIntegrationEvent } from '../../src/application/events/persist-integration-event';
import { createEventContext } from '../../src/application/events/create-event-context';
import { OutboxPublisherWorker } from '../../src/application/workers/outbox/outbox-publisher-worker';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from '../../src/application/workers/outbox/outbox-worker.options';
import { Money } from '../../src/domain/shared/value-objects/money';
import { WalletBalanceChanged } from '../../src/domain/messaging/events/wallet-balance-changed.event';
import { Wallet } from '../../src/domain/wallet/wallet';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { SqsIntegrationEventPublisher } from '../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
import {
  resolveAwsRegion,
  withTemporaryFifoQueue,
} from './helpers/localstack-sqs';
import {
  hasIntegrationDatabaseEnvironment,
  readIntegrationDatabaseConfig,
} from './helpers/integration-database';
import { withCleanupPreservingError } from './helpers/with-cleanup-preserving-error';

const PUBLISH_TIMEOUT_MS = 5_000;
const LEASE_MARGIN_MS = 5_000;

const databaseConfig = hasIntegrationDatabaseEnvironment()
  ? readIntegrationDatabaseConfig()
  : undefined;
const sqsEnvironmentConfigured = [
  process.env.SQS_ENDPOINT_URL,
  process.env.AWS_ACCESS_KEY_ID,
  process.env.AWS_SECRET_ACCESS_KEY,
  resolveAwsRegion(),
].every((value) => Boolean(value?.trim()));
const integrationEnvironmentConfigured =
  databaseConfig !== undefined && sqsEnvironmentConfigured;

describe.skipIf(!integrationEnvironmentConfigured)(
  'Outbox publisher PostgreSQL + LocalStack integration',
  () => {
    let orm: MikroORM;

    beforeAll(async () => {
      if (!databaseConfig) {
        throw new Error('Integration database configuration is required');
      }

      orm = await MikroORM.init({
        driver: PostgreSqlDriver,
        host: databaseConfig.host,
        port: databaseConfig.port,
        dbName: databaseConfig.databaseName,
        user: databaseConfig.user,
        password: databaseConfig.password,
        entities: [OutboxMessageEntity],
        metadataProvider: ReflectMetadataProvider,
      });
    });

    afterAll(async () => {
      if (orm) {
        await orm.close();
      }
    });

    it('publishes a committed Outbox event and persists its confirmation', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const eventTime = new Date();
        const walletId = randomUUID();
        const { wallet, openingEntry } = Wallet.open({
          id: walletId,
          playerId: randomUUID(),
          initialBalance: Money.from({
            amount: '25.00',
            currency: 'BRL',
          }),
          at: eventTime,
          openingTransactionId: randomUUID(),
          openingEntryId: randomUUID(),
        });
        if (!openingEntry) {
          throw new Error('Expected a positive wallet opening ledger entry');
        }

        const event = WalletBalanceChanged.from(
          wallet,
          openingEntry,
          createEventContext({
            correlationId: randomUUID(),
            causationId: randomUUID(),
          }),
        );
        const persistenceEm = orm.em.fork({ clear: true });
        let worker: OutboxPublisherWorker | undefined;
        await withCleanupPreservingError(
          'Outbox publisher integration test',
          async () => {
            await persistenceEm.transactional(async (transactionalEm) => {
              await persistIntegrationEvent(
                new MikroOrmOutboxRepository(transactionalEm),
                event,
                'Wallet',
              );
              await transactionalEm.flush();
            });

            const workerEm = orm.em.fork({ clear: true });
            const verificationEm = orm.em.fork({ clear: true });
            const repository = new MikroOrmOutboxRepository(workerEm);
            worker = new OutboxPublisherWorker(
              repository,
              new SqsIntegrationEventPublisher(
                queue.client,
                new ConfigService({ SQS_EVENTS_QUEUE_URL: queue.queueUrl }),
                PUBLISH_TIMEOUT_MS,
                createNativeTimeoutScheduler(),
              ),
              createWorkerOptions(),
              { now: () => new Date() } satisfies OutboxWorkerClock,
            );
            const activeWorker = worker;

            const persistedBeforeClaim = await verificationEm.findOne(
              OutboxMessageEntity,
              { eventId: event.eventId },
            );
            expect(persistedBeforeClaim?.payload).toEqual(event.toJSON());

            const firstCycle = await activeWorker.runOnce();
            expect(firstCycle).toMatchObject({
              claimed: 1,
              published: 1,
              confirmed: 1,
              publicationFailures: 0,
              retryScheduled: 0,
            });

            const receivedBody = await queue.receiveMessage(10_000);
            const receivedEnvelope: unknown = JSON.parse(receivedBody);
            expect(receivedEnvelope).toEqual(event.toJSON());
            expect(receivedEnvelope).toMatchObject({
              eventId: event.eventId,
              eventType: event.eventType,
              aggregateId: event.aggregateId,
              correlationId: event.correlationId,
              causationId: event.causationId,
              occurredAt: event.occurredAt.toISOString(),
              version: event.version,
              data: event.data,
            });

            const rows = (await verificationEm.getConnection().execute(
              `SELECT published_at, lease_token, lease_until, attempts,
                    next_attempt_at, last_error
             FROM outbox_messages
             WHERE event_id = ?`,
              [event.eventId],
            )) as Array<{
              published_at: Date | string | null;
              lease_token: string | null;
              lease_until: Date | string | null;
              attempts: number;
              next_attempt_at: Date | string;
              last_error: string | null;
            }>;
            expect(rows).toHaveLength(1);
            expect(rows[0]?.published_at).not.toBeNull();
            expect(rows[0]?.lease_token).toBeNull();
            expect(rows[0]?.lease_until).toBeNull();
            expect(rows[0]?.attempts).toBe(0);
            expect(rows[0]?.last_error).toBeNull();
            expect(rows[0]?.next_attempt_at).toBeDefined();

            const secondCycle = await activeWorker.runOnce();
            expect(secondCycle).toMatchObject({
              claimed: 0,
              published: 0,
              confirmed: 0,
            });
          },
          async () => {
            const cleanupErrors: unknown[] = [];
            try {
              await worker?.stopAndWait();
            } catch (error) {
              cleanupErrors.push(error);
            }
            try {
              await persistenceEm
                .getConnection()
                .execute('DELETE FROM outbox_messages WHERE event_id = ?', [
                  event.eventId,
                ]);
            } catch (error) {
              cleanupErrors.push(error);
            }
            if (cleanupErrors.length === 1) {
              throw cleanupErrors[0];
            }
            if (cleanupErrors.length > 1) {
              throw new AggregateError(
                cleanupErrors,
                'Failed to clean up Outbox publisher integration test',
              );
            }
          },
        );
      });
    });
  },
);

function createWorkerOptions(): OutboxWorkerOptions {
  const batchSize = 1;
  const requiredLeaseMs =
    batchSize * (PUBLISH_TIMEOUT_MS + LEASE_MARGIN_MS) + LEASE_MARGIN_MS;

  return {
    enabled: false,
    pollIntervalMs: 1_000,
    batchSize,
    publishTimeoutMs: PUBLISH_TIMEOUT_MS,
    leaseMarginPerMessageMs: LEASE_MARGIN_MS,
    leaseDurationMs: requiredLeaseMs + 1_000,
    maxBackoffMs: 30_000,
    shutdownTimeoutMs: PUBLISH_TIMEOUT_MS + 2 * LEASE_MARGIN_MS,
  };
}

function createNativeTimeoutScheduler() {
  return {
    schedule(callback: () => void, delayMs: number) {
      const timeout = setTimeout(callback, delayMs);
      return { cancel: () => clearTimeout(timeout) };
    },
  };
}
