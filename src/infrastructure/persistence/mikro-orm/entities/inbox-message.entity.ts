import {
  Check,
  Entity,
  Index,
  PrimaryKey,
  Property,
  Unique,
} from '@mikro-orm/decorators/legacy';

import type { JsonObject } from '../../../../domain/messaging/json-object';

@Entity({ tableName: 'inbox_messages' })
@Unique({
  name: 'uq_inbox_consumer_message',
  properties: ['consumerName', 'messageId'],
})
@Index({
  name: 'idx_inbox_unprocessed',
  properties: ['receivedAt'],
  where: '"processed_at" IS NULL',
})
@Check({
  name: 'chk_inbox_payload_hash',
  expression: '"payload_hash" ~ \'^[a-f0-9]{64}$\'',
})
@Check({
  name: 'chk_inbox_payload_object',
  expression: "jsonb_typeof(payload) = 'object'",
})
@Check({
  name: 'chk_inbox_processed_after_received',
  expression: 'processed_at IS NULL OR processed_at >= received_at',
})
export class InboxMessageEntity {
  @PrimaryKey({ type: 'uuid' })
  id!: string;

  @Property({ type: 'string', length: 255 })
  consumerName!: string;

  @Property({ type: 'string', length: 255 })
  messageId!: string;

  @Property({ type: 'string', length: 64 })
  payloadHash!: string;

  @Property({ type: 'json', columnType: 'jsonb' })
  payload!: JsonObject;

  @Property({ type: Date, columnType: 'timestamptz' })
  receivedAt!: Date;

  @Property({ type: Date, columnType: 'timestamptz', nullable: true })
  processedAt?: Date;

  @Property({ type: 'string', length: 20, default: 'pending' })
  status!: 'pending' | 'processing' | 'processed';

  @Property({ type: 'uuid', nullable: true })
  processingToken?: string;

  @Property({ type: Date, columnType: 'timestamptz', nullable: true })
  leaseUntil?: Date;

  @Property({ type: 'integer', default: 0 })
  receiveCount!: number;

  @Property({ type: Date, columnType: 'timestamptz' })
  nextAttemptAt!: Date;

  @Property({ type: 'text', nullable: true })
  lastError?: string;
}
