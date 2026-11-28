import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';
import { randomUUID } from 'node:crypto';

import type { OutboxRepository } from '../../../../application/ports/repositories/outbox.repository';
import { OutboxMessage } from '../../../../domain/messaging/outbox-message';
import type { OutboxMessageProps } from '../../../../domain/messaging/outbox-message.props';
import { OutboxMessageEntity } from '../entities/outbox-message.entity';

@Injectable()
export class MikroOrmOutboxRepository implements OutboxRepository {
  constructor(
    @Inject(EntityManager)
    private readonly em: EntityManager,
  ) {}

  async findByEventId(eventId: string): Promise<OutboxMessage | null> {
    const entity = await this.em.findOne(OutboxMessageEntity, { eventId });

    return entity ? this.toDomain(entity) : null;
  }

  async findDueUnpublished(at: Date, limit: number): Promise<OutboxMessage[]> {
    if (!(at instanceof Date) || Number.isNaN(at.getTime())) {
      throw new RangeError('Outbox due-query date must be valid');
    }

    if (!Number.isInteger(limit) || limit < 1) {
      throw new RangeError('Outbox due-query limit must be a positive integer');
    }

    const entities = await this.em.find(
      OutboxMessageEntity,
      {
        publishedAt: null,
        nextAttemptAt: { $lte: at },
        $or: [{ leaseUntil: null }, { leaseUntil: { $lte: at } }],
      },
      {
        orderBy: {
          nextAttemptAt: 'ASC',
          createdAt: 'ASC',
          id: 'ASC',
        },
        limit,
      },
    );

    return entities.map((entity) => this.toDomain(entity));
  }

  async claimDue(
    limit: number,
    leaseDurationMs: number,
  ): Promise<OutboxMessage[]> {
    if (!Number.isInteger(limit) || limit < 1) {
      throw new RangeError('Outbox claim limit must be a positive integer');
    }

    if (!Number.isSafeInteger(leaseDurationMs) || leaseDurationMs < 1) {
      throw new RangeError(
        'Outbox lease duration must be a positive safe integer',
      );
    }

    return this.em.transactional(
      async (transactionalEm) => {
        const transaction = transactionalEm.getTransactionContext();
        if (!transaction) {
          throw new Error('Outbox claim requires a transaction');
        }

        const selectedRows = (await transactionalEm.getConnection().execute(
          `WITH claim_time AS MATERIALIZED (
             SELECT clock_timestamp() AS claimed_at
           )
           SELECT outbox.id, claim_time.claimed_at
           FROM outbox_messages AS outbox
           CROSS JOIN claim_time
           WHERE outbox.published_at IS NULL
             AND outbox.next_attempt_at <= claim_time.claimed_at
             AND (
               outbox.lease_until IS NULL
               OR outbox.lease_until <= claim_time.claimed_at
             )
           ORDER BY outbox.next_attempt_at ASC, outbox.created_at ASC, outbox.id ASC
           LIMIT ?
           FOR UPDATE OF outbox SKIP LOCKED`,
          [limit],
          'all',
          transaction,
        )) as Array<{ id: string; claimed_at: Date | string }>;
        const ids = selectedRows.map((row) => row.id);

        if (ids.length === 0) {
          return [];
        }

        const entities = await transactionalEm.find(OutboxMessageEntity, {
          id: { $in: ids },
        });
        const entitiesById = new Map(
          entities.map((entity) => [entity.id, entity]),
        );
        const selectedRowsById = new Map(
          selectedRows.map((row) => [row.id, row]),
        );
        const messages: OutboxMessage[] = [];

        for (const id of ids) {
          const entity = entitiesById.get(id);
          const selectedRow = selectedRowsById.get(id);
          if (!entity || !selectedRow) {
            throw new Error(`Claimed Outbox message ${id} could not be loaded`);
          }

          const claimedAt = toDate(selectedRow.claimed_at);
          const leaseUntil = new Date(claimedAt.getTime() + leaseDurationMs);
          if (Number.isNaN(leaseUntil.getTime())) {
            throw new RangeError(
              'Outbox lease expiration must be a valid date',
            );
          }

          const message = this.toDomain(entity);
          const leaseToken = randomUUID();
          message.claim(leaseToken, leaseUntil, claimedAt);
          entity.leaseToken = leaseToken;
          entity.leaseUntil = leaseUntil;
          messages.push(message);
        }

        await transactionalEm.flush();
        return messages;
      },
      { clear: true },
    );
  }

  async markPublished(
    id: string,
    leaseToken: string,
    at: Date,
  ): Promise<boolean> {
    return this.updateClaimedMessage(id, leaseToken, (message) => {
      message.markPublished(at, leaseToken);
    });
  }

  async scheduleRetry(
    id: string,
    leaseToken: string,
    at: Date,
    error: string,
    maxBackoffMs: number,
  ): Promise<boolean> {
    return this.updateClaimedMessage(id, leaseToken, (message) => {
      message.scheduleRetry(at, leaseToken, error, maxBackoffMs);
    });
  }

  async save(message: OutboxMessage): Promise<void> {
    const data = {
      id: message.id,
      eventId: message.eventId,
      eventType: message.eventType,
      eventVersion: message.eventVersion,
      aggregateType: message.aggregateType,
      aggregateId: message.aggregateId,
      payload: message.payload,
      correlationId: message.correlationId ?? null,
      causationId: message.causationId ?? null,
      occurredAt: message.occurredAt,
      createdAt: message.createdAt,
      attempts: message.attempts,
      nextAttemptAt: message.nextAttemptAt,
      publishedAt: message.publishedAt ?? null,
      leaseToken: message.leaseToken ?? null,
      leaseUntil: message.leaseUntil ?? null,
      lastError: message.lastError ?? null,
    };

    await this.em.insert(OutboxMessageEntity, data);
  }

  private async updateClaimedMessage(
    id: string,
    leaseToken: string,
    transition: (message: OutboxMessage) => void,
  ): Promise<boolean> {
    return this.em.transactional(
      async (transactionalEm) => {
        const transaction = transactionalEm.getTransactionContext();
        if (!transaction) {
          throw new Error('Outbox state transition requires a transaction');
        }

        const entity = await transactionalEm.findOne(OutboxMessageEntity, {
          id,
          leaseToken,
          publishedAt: null,
        });

        if (!entity) {
          return false;
        }

        const message = this.toDomain(entity);
        transition(message);
        const updatedRows = (await transactionalEm.getConnection().execute(
          `UPDATE outbox_messages
             SET attempts = ?,
                 next_attempt_at = ?,
                 published_at = ?,
                 lease_token = ?,
                 lease_until = ?,
                 last_error = ?
             WHERE id = ?
               AND lease_token = ?
               AND published_at IS NULL
             RETURNING id`,
          [
            message.attempts,
            message.nextAttemptAt,
            message.publishedAt ?? null,
            message.leaseToken ?? null,
            message.leaseUntil ?? null,
            message.lastError ?? null,
            id,
            leaseToken,
          ],
          'all',
          transaction,
        )) as Array<{ id: string }>;

        return updatedRows.length === 1;
      },
      { clear: true },
    );
  }

  private toDomain(entity: OutboxMessageEntity): OutboxMessage {
    const props: OutboxMessageProps = {
      id: entity.id,
      eventId: entity.eventId,
      eventType: entity.eventType,
      eventVersion: entity.eventVersion,
      aggregateType: entity.aggregateType,
      aggregateId: entity.aggregateId,
      payload: entity.payload,
      correlationId: entity.correlationId ?? undefined,
      causationId: entity.causationId ?? undefined,
      occurredAt: entity.occurredAt,
      createdAt: entity.createdAt,
      attempts: entity.attempts,
      nextAttemptAt: entity.nextAttemptAt,
      publishedAt: entity.publishedAt ?? undefined,
      leaseToken: entity.leaseToken ?? undefined,
      leaseUntil: entity.leaseUntil ?? undefined,
      lastError: entity.lastError ?? undefined,
    };

    return OutboxMessage.rehydrate(props);
  }
}

function toDate(value: Date | string): Date {
  const date = value instanceof Date ? value : new Date(value);

  if (Number.isNaN(date.getTime())) {
    throw new Error('PostgreSQL returned an invalid timestamp');
  }

  return date;
}
