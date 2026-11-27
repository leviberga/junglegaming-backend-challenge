import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';

import { InboxMessage } from '../../src/domain/messaging/inbox-message';
import type { ReceiveInboxMessageProps } from '../../src/domain/messaging/inbox-message.props';
import { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import type { OutboxMessageProps } from '../../src/domain/messaging/outbox-message.props';
import { InboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmTransactionManager } from '../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmInboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';

const databaseConfigured = [
  process.env.DB_HOST,
  process.env.DB_PORT,
  process.env.DB_NAME,
  process.env.DB_USER,
  process.env.DB_PASSWORD,
].every(Boolean);

describe.skipIf(!databaseConfigured)(
  'Inbox and Outbox PostgreSQL persistence',
  () => {
    let orm: MikroORM;

    beforeAll(async () => {
      orm = await MikroORM.init({
        driver: PostgreSqlDriver,
        host: process.env.DB_HOST,
        port: Number(process.env.DB_PORT),
        dbName: process.env.DB_NAME,
        user: process.env.DB_USER,
        password: process.env.DB_PASSWORD,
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
