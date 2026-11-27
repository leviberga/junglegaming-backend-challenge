import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

import type { InboxRepository } from '../../../../application/ports/repositories/inbox.repository';
import { InboxMessage } from '../../../../domain/messaging/inbox-message';
import type { InboxMessageProps } from '../../../../domain/messaging/inbox-message.props';
import { InboxMessageEntity } from '../entities/inbox-message.entity';

@Injectable()
export class MikroOrmInboxRepository implements InboxRepository {
  constructor(
    @Inject(EntityManager)
    private readonly em: EntityManager,
  ) {}

  async findByConsumerAndMessageId(
    consumerName: string,
    messageId: string,
  ): Promise<InboxMessage | null> {
    const entity = await this.em.findOne(InboxMessageEntity, {
      consumerName,
      messageId,
    });

    return entity ? this.toDomain(entity) : null;
  }

  async save(message: InboxMessage): Promise<void> {
    let entity = await this.em.findOne(InboxMessageEntity, { id: message.id });

    const data = {
      id: message.id,
      consumerName: message.consumerName,
      messageId: message.messageId,
      payloadHash: message.payloadHash,
      payload: message.payload,
      receivedAt: message.receivedAt,
      processedAt: message.processedAt ?? null,
    };

    if (!entity) {
      entity = this.em.create(InboxMessageEntity, data);
    } else {
      Object.assign(entity, data);
    }

    this.em.persist(entity);
  }

  private toDomain(entity: InboxMessageEntity): InboxMessage {
    const props: InboxMessageProps = {
      id: entity.id,
      consumerName: entity.consumerName,
      messageId: entity.messageId,
      payloadHash: entity.payloadHash,
      payload: entity.payload,
      receivedAt: entity.receivedAt,
      processedAt: entity.processedAt ?? undefined,
    };

    return InboxMessage.rehydrate(props);
  }
}
