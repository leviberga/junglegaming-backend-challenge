import {
  Check,
  Entity,
  Index,
  PrimaryKey,
  Property,
  Unique,
} from '@mikro-orm/decorators/legacy';

import type { JsonObject } from '../../../../domain/messaging/json-object';

@Entity({ tableName: 'outbox_messages' })
@Unique({
  name: 'uq_outbox_event_id',
  properties: ['eventId'],
})
@Index({
  name: 'idx_outbox_due_unpublished',
  properties: ['nextAttemptAt', 'leaseUntil', 'createdAt', 'id'],
  where: '"published_at" IS NULL',
})
@Check({
  name: 'chk_outbox_event_version',
  expression: 'event_version > 0',
})
@Check({
  name: 'chk_outbox_attempts',
  expression: 'attempts >= 0',
})
@Check({
  name: 'chk_outbox_payload_object',
  expression: "jsonb_typeof(payload) = 'object'",
})
@Check({
  name: 'chk_outbox_lease_pair',
  expression:
    '(lease_token IS NULL AND lease_until IS NULL) OR (lease_token IS NOT NULL AND lease_until IS NOT NULL)',
})
@Check({
  name: 'chk_outbox_published_without_lease',
  expression:
    'published_at IS NULL OR (lease_token IS NULL AND lease_until IS NULL)',
})
export class OutboxMessageEntity {
  @PrimaryKey({ type: 'uuid' })
  id!: string;

  @Property({ type: 'string', length: 255 })
  eventId!: string;

  @Property({ type: 'string', length: 255 })
  eventType!: string;

  @Property({ type: 'integer' })
  eventVersion!: number;

  @Property({ type: 'string', length: 255 })
  aggregateType!: string;

  @Property({ type: 'string', length: 255 })
  aggregateId!: string;

  @Property({ type: 'json', columnType: 'jsonb' })
  payload!: JsonObject;

  @Property({ type: 'string', length: 255, nullable: true })
  correlationId?: string;

  @Property({ type: 'string', length: 255, nullable: true })
  causationId?: string;

  @Property({ type: Date, columnType: 'timestamptz' })
  occurredAt!: Date;

  @Property({ type: Date, columnType: 'timestamptz' })
  createdAt!: Date;

  @Property({ type: 'integer', default: 0 })
  attempts!: number;

  @Property({ type: Date, columnType: 'timestamptz' })
  nextAttemptAt!: Date;

  @Property({ type: Date, columnType: 'timestamptz', nullable: true })
  publishedAt?: Date;

  @Property({ type: 'uuid', nullable: true })
  leaseToken?: string;

  @Property({ type: Date, columnType: 'timestamptz', nullable: true })
  leaseUntil?: Date;

  @Property({ type: 'text', nullable: true })
  lastError?: string;
}
