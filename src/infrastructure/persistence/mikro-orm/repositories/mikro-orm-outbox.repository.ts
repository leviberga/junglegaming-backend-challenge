import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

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

  async save(message: OutboxMessage): Promise<void> {
    let entity = await this.em.findOne(OutboxMessageEntity, {
      id: message.id,
    });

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

    if (!entity) {
      entity = this.em.create(OutboxMessageEntity, data);
    } else {
      Object.assign(entity, data);
    }

    this.em.persist(entity);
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
