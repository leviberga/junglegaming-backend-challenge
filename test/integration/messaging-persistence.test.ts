import {
  afterAll,
  beforeAll,
  describe,
  expect,
  it,
  setSystemTime,
} from 'bun:test';
import { randomUUID } from 'node:crypto';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import {
  EntityManager,
  MikroORM,
  PostgreSqlDriver,
} from '@mikro-orm/postgresql';

import { InboxMessage } from '../../src/domain/messaging/inbox-message';
import type { ReceiveInboxMessageProps } from '../../src/domain/messaging/inbox-message.props';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import type { OutboxMessageProps } from '../../src/domain/messaging/outbox-message.props';
import { InboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmTransactionManager } from '../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmInboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { readOptionalIntegrationDatabaseConfig } from './helpers/integration-database';

const databaseConfig = readOptionalIntegrationDatabaseConfig();

describe.skipIf(!databaseConfig)(
  'Inbox and Outbox PostgreSQL persistence',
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
        entities: [InboxMessageEntity, OutboxMessageEntity],
        metadataProvider: ReflectMetadataProvider,
      });
    });

    afterAll(async () => {
      if (orm) {
        await orm.close();
      }
    });

    it('creates and reads an Inbox message', async () => {
      const context = createContext(orm);
      const message = context.createInbox();

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.inboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const persisted = await context.transactionManager.runInTransaction(
          () =>
            context.inboxRepository.findByConsumerAndMessageId(
              message.consumerName,
              message.messageId,
            ),
        );

        expect(persisted?.id).toBe(message.id);
        expect(persisted?.payloadHash).toBe(message.payloadHash);
        expect(persisted?.payload).toEqual(message.payload);
      } finally {
        await context.cleanup();
      }
    });

    it('confirms Inbox processing with PostgreSQL time when the application clock is behind', async () => {
      const context = createContext(orm);
      const message = context.createInbox();
      const token = randomUUID();
      const applicationTime = new Date('2000-01-01T00:00:00.000Z');

      try {
        await context.transactionManager.runInTransaction(async () => {
          const claim = await context.inboxRepository.claimProcessing(
            message.consumerName,
            message.messageId,
            message.payloadHash,
            message.payload,
            token,
            60_000,
          );
          expect(claim.kind).toBe('claimed');
          const transaction = context.em.getTransactionContext();
          const before = (await context.em
            .getConnection()
            .execute(
              'SELECT clock_timestamp()::text AS database_time',
              [],
              'all',
              transaction,
            )) as Array<{ database_time: string }>;
          const databaseTime = before[0]?.database_time;
          if (!databaseTime) throw new Error('PostgreSQL clock is unavailable');

          setSystemTime(applicationTime);
          try {
            expect(new Date().toISOString()).toBe(
              applicationTime.toISOString(),
            );
            expect(
              await context.inboxRepository.markProcessed(
                message.consumerName,
                message.messageId,
                token,
              ),
            ).toBe(true);
          } finally {
            setSystemTime();
          }

          const rows = (await context.em.getConnection().execute(
            `SELECT status, processed_at >= received_at AS respects_constraint,
                    processed_at >= ?::timestamptz AS after_database_start,
                    processed_at <= clock_timestamp() AS before_database_end,
                    received_at > ?::timestamptz AS after_application_time
             FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
            [
              databaseTime,
              applicationTime.toISOString(),
              message.consumerName,
              message.messageId,
            ],
            'all',
            transaction,
          )) as Array<{
            status: string;
            respects_constraint: boolean;
            after_database_start: boolean;
            before_database_end: boolean;
            after_application_time: boolean;
          }>;
          expect(rows).toEqual([
            {
              status: 'processed',
              respects_constraint: true,
              after_database_start: true,
              before_database_end: true,
              after_application_time: true,
            },
          ]);
        });
      } finally {
        await context.cleanup();
      }
    });

    it('enforces Inbox uniqueness for a consumer and logical message ID', async () => {
      const context = createContext(orm);
      const first = context.createInbox();
      const duplicate = context.createInbox({
        id: randomUUID(),
        consumerName: first.consumerName,
        messageId: first.messageId,
        payloadHash: 'b'.repeat(64),
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.inboxRepository.save(first);
          await context.transactionManager.flush();
        });

        const duplicateError = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            await context.inboxRepository.save(duplicate);
            await context.transactionManager.flush();
          }),
        );
        expect(duplicateError).toBeInstanceOf(Error);

        const persisted = await context.transactionManager.runInTransaction(
          () =>
            context.inboxRepository.findByConsumerAndMessageId(
              first.consumerName,
              first.messageId,
            ),
        );

        expect(persisted?.id).toBe(first.id);
        expect(() =>
          persisted?.assertPayloadHashMatches(duplicate.payloadHash),
        ).toThrow();
      } finally {
        await context.cleanup();
      }
    });

    it('persists an Outbox event with a stable event ID', async () => {
      const context = createContext(orm);
      const message = context.createOutbox();

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(message.eventId),
        );

        expect(persisted?.id).toBe(message.id);
        expect(persisted?.payload).toEqual(message.payload);
        expect(persisted?.attempts).toBe(0);
        expect(persisted?.nextAttemptAt).toEqual(message.createdAt);
      } finally {
        await context.cleanup();
      }
    });

    it('enforces Outbox uniqueness for event IDs', async () => {
      const context = createContext(orm);
      const first = context.createOutbox();
      const duplicate = context.createOutbox({
        id: randomUUID(),
        eventId: first.eventId,
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(first);
          await context.transactionManager.flush();
        });

        const duplicateError = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            await context.outboxRepository.save(duplicate);
            await context.transactionManager.flush();
          }),
        );
        expect(duplicateError).toBeInstanceOf(Error);

        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(first.eventId),
        );

        expect(persisted?.id).toBe(first.id);
      } finally {
        await context.cleanup();
      }
    });

    it('does not allow save to overwrite an existing Outbox row', async () => {
      const context = createContext(orm);
      const original = context.createOutbox();
      const attemptedOverwrite = context.createOutbox({
        id: original.id,
        eventId: `event-${randomUUID()}`,
        payload: { changed: true },
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(original);
          await context.transactionManager.flush();
        });

        const duplicateIdError = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            await context.outboxRepository.save(attemptedOverwrite);
            await context.transactionManager.flush();
          }),
        );
        expect(duplicateIdError).toBeInstanceOf(Error);

        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(original.eventId),
        );
        expect(persisted?.id).toBe(original.id);
        expect(persisted?.payload).toEqual(original.payload);
        expect(
          await context.outboxRepository.findByEventId(
            attemptedOverwrite.eventId,
          ),
        ).toBeNull();
      } finally {
        await context.cleanup();
      }
    });

    it('queries due unpublished events and excludes active leases and future retries', async () => {
      const context = createContext(orm);
      const now = new Date('2026-03-01T10:00:00.000Z');
      const due = context.createOutbox({ createdAt: now });
      const expiredLease = context.createOutbox({
        id: randomUUID(),
        eventId: `event-${randomUUID()}`,
        createdAt: now,
        leaseToken: randomUUID(),
        leaseUntil: new Date('2026-03-01T09:59:00.000Z'),
      });
      const activeLease = context.createOutbox({
        id: randomUUID(),
        eventId: `event-${randomUUID()}`,
        createdAt: now,
        leaseToken: randomUUID(),
        leaseUntil: new Date('2026-03-01T10:01:00.000Z'),
      });
      const futureRetry = context.createOutbox({
        id: randomUUID(),
        eventId: `event-${randomUUID()}`,
        createdAt: now,
        nextAttemptAt: new Date('2026-03-01T10:02:00.000Z'),
      });
      const published = context.createOutbox({
        id: randomUUID(),
        eventId: `event-${randomUUID()}`,
        createdAt: now,
        publishedAt: new Date('2026-03-01T09:59:30.000Z'),
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          for (const message of [
            due,
            expiredLease,
            activeLease,
            futureRetry,
            published,
          ]) {
            await context.outboxRepository.save(message);
          }

          await context.transactionManager.flush();
        });

        const pending = await context.transactionManager.runInTransaction(() =>
          context.outboxRepository.findDueUnpublished(now, 100),
        );
        const eventIds = pending.map((message) => message.eventId);

        expect(eventIds).toContain(due.eventId);
        expect(eventIds).toContain(expiredLease.eventId);
        expect(eventIds).not.toContain(activeLease.eventId);
        expect(eventIds).not.toContain(futureRetry.eventId);
        expect(eventIds).not.toContain(published.eventId);
      } finally {
        await context.cleanup();
      }
    });

    it('claims due events using database time and excludes an active lease', async () => {
      const context = createContext(orm);
      const createdAt = new Date('2000-03-01T10:00:00.000Z');
      const message = context.createOutbox({ createdAt });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const beforeClaim = await getDatabaseTime(context.em);
        const [claimed] = await context.outboxRepository.claimDue(10, 60_000);
        const afterClaim = await getDatabaseTime(context.em);
        const subsequentClaim = await context.outboxRepository.claimDue(
          10,
          60_000,
        );

        expect(claimed?.eventId).toBe(message.eventId);
        expect(claimed?.leaseToken).toMatch(
          /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
        );
        expect(claimed?.leaseUntil?.getTime()).toBeGreaterThanOrEqual(
          beforeClaim.getTime() + 60_000,
        );
        expect(claimed?.leaseUntil?.getTime()).toBeLessThanOrEqual(
          afterClaim.getTime() + 60_000,
        );
        expect(subsequentClaim).toEqual([]);
      } finally {
        await context.cleanup();
      }
    });

    it('skips a row locked by another transaction and claims a different due row', async () => {
      const holderContext = createContext(orm);
      const claimContext = createContext(orm);
      const lockedMessage = holderContext.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });
      const availableMessage = holderContext.createOutbox({
        createdAt: new Date('2000-03-01T10:01:00.000Z'),
      });
      let signalLockAcquired!: () => void;
      const lockAcquired = new Promise<void>((resolve) => {
        signalLockAcquired = resolve;
      });
      let releaseLock!: () => void;
      const lockRelease = new Promise<void>((resolve) => {
        releaseLock = resolve;
      });
      let holdingTransaction: Promise<void> | undefined;
      let claimPromise: Promise<OutboxMessage[]> | undefined;
      let holderBackendPid: number | undefined;

      try {
        expect(holderContext.em).not.toBe(claimContext.em);
        await holderContext.transactionManager.runInTransaction(async () => {
          await holderContext.outboxRepository.save(lockedMessage);
          await holderContext.outboxRepository.save(availableMessage);
          await holderContext.transactionManager.flush();
        });

        holdingTransaction = holderContext.em.transactional(
          async (transactionalEm) => {
            const transaction = transactionalEm.getTransactionContext();
            if (!transaction) {
              throw new Error('Test row lock requires a transaction');
            }

            const lockRows = (await transactionalEm.getConnection().execute(
              `SELECT id, pg_backend_pid() AS backend_pid
                 FROM outbox_messages
                 WHERE id = ?
                 FOR UPDATE`,
              [lockedMessage.id],
              'all',
              transaction,
            )) as Array<{ backend_pid: number }>;
            holderBackendPid = lockRows[0]?.backend_pid;
            if (!holderBackendPid) {
              throw new Error('Test failed to acquire the expected row lock');
            }
            signalLockAcquired();
            await lockRelease;
          },
          { clear: true },
        );
        await Promise.race([
          lockAcquired,
          holdingTransaction.then(() => {
            throw new Error('Row-lock transaction ended before signaling');
          }),
        ]);

        claimPromise = claimContext.outboxRepository.claimDue(1, 60_000);
        const [claimed] = await withTimeout(
          claimPromise,
          5_000,
          'claimDue blocked on a row locked by another transaction',
        );

        expect(claimed?.id).toBe(availableMessage.id);
        const backendRows = (await claimContext.em
          .getConnection()
          .execute('SELECT pg_backend_pid() AS backend_pid')) as Array<{
          backend_pid: number;
        }>;
        expect(backendRows[0]?.backend_pid).not.toBe(holderBackendPid);
        const lockedRows = (await claimContext.em
          .getConnection()
          .execute('SELECT lease_token FROM outbox_messages WHERE id = ?', [
            lockedMessage.id,
          ])) as Array<{ lease_token: string | null }>;
        expect(lockedRows[0]?.lease_token).toBeNull();
      } finally {
        releaseLock();
        try {
          await holdingTransaction;
          await claimPromise?.catch(() => undefined);
        } finally {
          await Promise.all([holderContext.cleanup(), claimContext.cleanup()]);
        }
      }
    });

    it('reclaims an expired lease with a new token', async () => {
      const context = createContext(orm);
      const leaseDurationMs = 60_000;
      const message = context.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const [firstClaim] = await context.outboxRepository.claimDue(
          1,
          leaseDurationMs,
        );
        await context.em.getConnection().execute(
          `UPDATE outbox_messages
           SET lease_until = clock_timestamp() - interval '1 second'
           WHERE id = ?`,
          [message.id],
        );
        const [reclaimed] = await context.outboxRepository.claimDue(
          1,
          leaseDurationMs,
        );

        expect(reclaimed?.id).toBe(message.id);
        expect(reclaimed?.leaseToken).not.toBe(firstClaim?.leaseToken);
        expect(reclaimed?.leaseUntil?.getTime()).toBeGreaterThan(
          firstClaim!.leaseUntil!.getTime(),
        );
      } finally {
        await context.cleanup();
      }
    });

    it('rejects stale lease tokens for publication and retry', async () => {
      const context = createContext(orm);
      const leaseDurationMs = 60_000;
      const message = context.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const [firstClaim] = await context.outboxRepository.claimDue(
          1,
          leaseDurationMs,
        );
        await context.em.getConnection().execute(
          `UPDATE outbox_messages
           SET lease_until = clock_timestamp() - interval '1 second'
           WHERE id = ?`,
          [message.id],
        );
        const [currentClaim] = await context.outboxRepository.claimDue(
          1,
          leaseDurationMs,
        );

        expect(
          await context.outboxRepository.markPublished(
            message.id,
            firstClaim!.leaseToken!,
            await getDatabaseTime(context.em),
          ),
        ).toBe(false);
        expect(
          await context.outboxRepository.scheduleRetry(
            message.id,
            firstClaim!.leaseToken!,
            await getDatabaseTime(context.em),
            'stale publisher failure',
            5_000,
          ),
        ).toBe(false);

        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(message.eventId),
        );
        expect(persisted?.leaseToken).toBe(currentClaim?.leaseToken);
        expect(persisted?.attempts).toBe(0);
        expect(persisted?.publishedAt).toBeUndefined();
      } finally {
        await context.cleanup();
      }
    });

    it('persists retry attempts and backoff before making the event due again', async () => {
      const context = createContext(orm);
      const message = context.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });
      const maxBackoffMs = 5_000;

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const [claim] = await context.outboxRepository.claimDue(1, 60_000);
        const retryAt = await getDatabaseTime(context.em);
        expect(
          await context.outboxRepository.scheduleRetry(
            message.id,
            claim!.leaseToken!,
            retryAt,
            'temporary broker failure',
            maxBackoffMs,
          ),
        ).toBe(true);

        const scheduledRetryAt = new Date(retryAt.getTime() + 1_000);
        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(message.eventId),
        );
        expect(persisted?.attempts).toBe(1);
        expect(persisted?.nextAttemptAt).toEqual(scheduledRetryAt);
        expect(persisted?.lastError).toBe('temporary broker failure');
        expect(persisted?.leaseToken).toBeUndefined();
        expect(
          await context.outboxRepository.findDueUnpublished(
            new Date(scheduledRetryAt.getTime() - 1),
            1,
          ),
        ).toEqual([]);

        await context.em.getConnection().execute(
          `UPDATE outbox_messages
           SET next_attempt_at = clock_timestamp() - interval '1 second'
           WHERE id = ?`,
          [message.id],
        );

        const [retryClaim] = await context.outboxRepository.claimDue(1, 60_000);
        expect(retryClaim?.id).toBe(message.id);
        expect(retryClaim?.attempts).toBe(1);
        expect(retryClaim?.lastError).toBe('temporary broker failure');
      } finally {
        await context.cleanup();
      }
    });

    it('never claims a published event', async () => {
      const context = createContext(orm);
      const message = context.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        const [claim] = await context.outboxRepository.claimDue(1, 60_000);
        expect(
          await context.outboxRepository.markPublished(
            message.id,
            claim!.leaseToken!,
            await getDatabaseTime(context.em),
          ),
        ).toBe(true);
        expect(
          await context.outboxRepository.markPublished(
            message.id,
            claim!.leaseToken!,
            await getDatabaseTime(context.em),
          ),
        ).toBe(false);

        expect(await context.outboxRepository.claimDue(1, 60_000)).toEqual([]);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back a claim when PostgreSQL fails while updating the lease', async () => {
      const context = createContext(orm);
      const message = context.createOutbox({
        createdAt: new Date('2000-03-01T10:00:00.000Z'),
      });
      const suffix = randomUUID().replaceAll('-', '');
      const functionName = `fail_outbox_claim_${suffix}`;
      const triggerName = `fail_outbox_claim_${suffix}`;
      let triggerCreated = false;

      try {
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
        });

        await context.em.getConnection().execute(
          `CREATE FUNCTION "${functionName}"() RETURNS trigger
           LANGUAGE plpgsql AS $$
           BEGIN
             RAISE EXCEPTION 'forced outbox claim failure';
           END;
           $$`,
        );
        await context.em.getConnection().execute(
          `CREATE TRIGGER "${triggerName}"
           AFTER UPDATE OF lease_token ON outbox_messages
           FOR EACH ROW EXECUTE FUNCTION "${functionName}"()`,
        );
        triggerCreated = true;

        const claimError = await captureRejection(
          context.outboxRepository.claimDue(1, 60_000),
        );
        expect(claimError).toBeInstanceOf(Error);

        const persisted = await context.transactionManager.runInTransaction(
          () => context.outboxRepository.findByEventId(message.eventId),
        );
        expect(persisted?.leaseToken).toBeUndefined();
        expect(persisted?.leaseUntil).toBeUndefined();
      } finally {
        if (triggerCreated) {
          await context.em
            .getConnection()
            .execute(
              `DROP TRIGGER IF EXISTS "${triggerName}" ON outbox_messages`,
            );
        }
        await context.em
          .getConnection()
          .execute(`DROP FUNCTION IF EXISTS "${functionName}"()`);
        await context.cleanup();
      }
    });

    it('has the required uniqueness, due-query, payload, and lease constraints', async () => {
      const context = createContext(orm);

      try {
        const schemaObjects = await context.em.getConnection().execute(
          `SELECT indexname AS object_name, indexdef AS definition
         FROM pg_indexes
         WHERE schemaname = 'public'
           AND tablename IN ('inbox_messages', 'outbox_messages')
         UNION ALL
         SELECT conname AS object_name, pg_get_constraintdef(oid) AS definition
         FROM pg_constraint
         WHERE conrelid IN ('inbox_messages'::regclass, 'outbox_messages'::regclass)`,
        );
        const schema = JSON.stringify(schemaObjects);

        expect(schema).toContain('uq_inbox_consumer_message');
        expect(schema).toContain('uq_outbox_event_id');
        expect(schema).toContain('idx_outbox_due_unpublished');
        expect(schema).toContain('chk_outbox_lease_pair');
        expect(schema).toContain('chk_outbox_published_without_lease');
        expect(schema).toContain('chk_inbox_payload_hash');
        expect(schema).toContain('chk_outbox_attempts');
        expect(schema).toContain('^[a-f0-9]{64}$');

        const persisted = context.createOutbox();
        await context.transactionManager.runInTransaction(async () => {
          await context.outboxRepository.save(persisted);
          await context.transactionManager.flush();
        });

        const constraintError = await captureRejection(
          context.em
            .getConnection()
            .execute(
              'UPDATE outbox_messages SET lease_token = ? WHERE id = ?',
              [randomUUID(), persisted.id],
            ),
        );
        expect(constraintError).toBeInstanceOf(Error);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back Inbox and Outbox inserts together in one PostgreSQL transaction', async () => {
      const context = createContext(orm);
      const inbox = context.createInbox();
      const outbox = context.createOutbox();

      try {
        const transactionError = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            await context.inboxRepository.save(inbox);
            await context.outboxRepository.save(outbox);
            await context.transactionManager.flush();
            throw new Error('force rollback');
          }),
        );
        expect(transactionError).toMatchObject({ message: 'force rollback' });

        const [persistedInbox, persistedOutbox] =
          await context.transactionManager.runInTransaction(async () =>
            Promise.all([
              context.inboxRepository.findByConsumerAndMessageId(
                inbox.consumerName,
                inbox.messageId,
              ),
              context.outboxRepository.findByEventId(outbox.eventId),
            ]),
          );

        expect(persistedInbox).toBeNull();
        expect(persistedOutbox).toBeNull();
      } finally {
        await context.cleanup();
      }
    });
  },
);

function createContext(orm: MikroORM) {
  const em = orm.em.fork({ useContext: true });
  const transactionManager = new MikroOrmTransactionManager(em);
  const inboxRepository = new MikroOrmInboxRepository(em);
  const outboxRepository = new MikroOrmOutboxRepository(em);
  const consumerName = `integration-${randomUUID()}`;
  const createdOutboxIds: string[] = [];

  return {
    em,
    transactionManager,
    inboxRepository,
    outboxRepository,
    createInbox(overrides: Partial<ReceiveInboxMessageProps> = {}) {
      return InboxMessage.receive({
        id: randomUUID(),
        consumerName,
        messageId: `message-${randomUUID()}`,
        payloadHash: 'a'.repeat(64),
        payload: {
          transactionId: 'external-transaction',
          amount: { amount: '10.25', currency: 'BRL' },
        },
        receivedAt: new Date('2026-03-01T10:00:00.000Z'),
        ...overrides,
      });
    },
    createOutbox(overrides: Partial<OutboxMessageProps> = {}) {
      const id = overrides.id ?? randomUUID();
      createdOutboxIds.push(id);

      return OutboxMessage.rehydrate({
        id,
        eventId: `event-${randomUUID()}`,
        eventType: 'wager.processed',
        eventVersion: 1,
        aggregateType: 'wager-transaction',
        aggregateId: randomUUID(),
        payload: {
          transactionId: 'external-transaction',
          amount: { amount: '10.25', currency: 'BRL' },
        },
        occurredAt: new Date('2026-03-01T10:00:00.000Z'),
        createdAt: new Date('2026-03-01T10:00:00.000Z'),
        ...overrides,
      });
    },
    async cleanup() {
      await em.nativeDelete(InboxMessageEntity, { consumerName });
      if (createdOutboxIds.length > 0) {
        await em.nativeDelete(OutboxMessageEntity, {
          id: { $in: createdOutboxIds },
        });
      }
    },
  };
}

async function captureRejection(operation: Promise<unknown>): Promise<unknown> {
  try {
    await operation;
  } catch (error) {
    return error;
  }

  throw new Error('Expected operation to reject');
}

async function getDatabaseTime(em: EntityManager): Promise<Date> {
  const rows = (await em
    .getConnection()
    .execute('SELECT clock_timestamp() AS database_time')) as Array<{
    database_time: Date | string;
  }>;
  const rawDatabaseTime = rows[0]?.database_time;
  const databaseTime =
    rawDatabaseTime instanceof Date
      ? rawDatabaseTime
      : new Date(rawDatabaseTime ?? Number.NaN);

  if (Number.isNaN(databaseTime.getTime())) {
    throw new Error('PostgreSQL returned an invalid database timestamp');
  }

  return databaseTime;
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
      new Promise<T>((_, reject) => {
        timeout = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timeout) {
      clearTimeout(timeout);
    }
  }
}
