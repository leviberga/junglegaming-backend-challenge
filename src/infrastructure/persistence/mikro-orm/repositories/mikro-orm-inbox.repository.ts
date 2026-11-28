import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

import type { InboxRepository } from '../../../../application/ports/repositories/inbox.repository';
import { InboxMessage } from '../../../../domain/messaging/inbox-message';
import type { InboxMessageProps } from '../../../../domain/messaging/inbox-message.props';
import type { JsonObject } from '../../../../domain/messaging/json-object';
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
      status: message.status,
      processingToken: message.processingToken ?? null,
      leaseUntil: message.leaseUntil ?? null,
      receiveCount: message.receiveCount,
      nextAttemptAt: message.nextAttemptAt,
      lastError: message.lastError ?? null,
    };

    if (!entity) {
      entity = this.em.create(InboxMessageEntity, data);
    } else {
      Object.assign(entity, data);
    }

    this.em.persist(entity);
  }

  async claimProcessing(
    consumerName: string,
    messageId: string,
    payloadHash: string,
    payload: InboxMessage['payload'],
    leaseToken: string,
    leaseDurationMs: number,
  ): Promise<
    | { kind: 'claimed'; message: InboxMessage }
    | { kind: 'processed'; message: InboxMessage }
    | { kind: 'processing'; message: InboxMessage }
    | { kind: 'deferred'; delaySeconds: number }
    | { kind: 'conflict'; message: InboxMessage }
  > {
    if (!Number.isSafeInteger(leaseDurationMs) || leaseDurationMs < 1) {
      throw new RangeError('Inbox lease duration must be a positive integer');
    }

    const transaction = this.em.getTransactionContext();
    if (!transaction) {
      throw new Error('Inbox claim requires a transaction');
    }

    const inserted = (await this.em.getConnection().execute(
      `INSERT INTO inbox_messages (
         id, consumer_name, message_id, payload_hash, payload,
         received_at, processed_at, status, processing_token,
         lease_until, receive_count, next_attempt_at, last_error
       )
       VALUES (
         gen_random_uuid(), ?, ?, ?, ?::jsonb,
         clock_timestamp(), NULL, 'processing', ?,
         clock_timestamp() + (? * interval '1 millisecond'),
         1, clock_timestamp(), NULL
       )
       ON CONFLICT (consumer_name, message_id) DO NOTHING
       RETURNING id`,
      [
        consumerName,
        messageId,
        payloadHash,
        JSON.stringify(payload),
        leaseToken,
        leaseDurationMs,
      ],
      'all',
      transaction,
    )) as Array<{ id: string }>;

    const rows = (await this.em.getConnection().execute(
      `SELECT id, consumer_name, message_id, payload_hash, payload,
              received_at, processed_at, status, processing_token,
              lease_until, receive_count, next_attempt_at, last_error
       FROM inbox_messages
       WHERE consumer_name = ? AND message_id = ?
       FOR UPDATE`,
      [consumerName, messageId],
      'all',
      transaction,
    )) as Array<{
      id: string;
      consumer_name: string;
      message_id: string;
      payload_hash: string;
      payload: Record<string, unknown>;
      received_at: Date | string;
      processed_at: Date | string | null;
      status: 'pending' | 'processing' | 'processed';
      processing_token: string | null;
      lease_until: Date | string | null;
      receive_count: number;
      next_attempt_at: Date | string;
      last_error: string | null;
    }>;

    const row = rows[0];
    if (!row) {
      throw new Error(
        `Inbox message ${consumerName}/${messageId} could not be loaded after claim`,
      );
    }

    const message = this.toDomainRow(row);
    if (message.payloadHash !== payloadHash) {
      return { kind: 'conflict', message };
    }
    if (inserted.length === 1) {
      return { kind: 'claimed', message };
    }
    if (message.status === 'processed') {
      return { kind: 'processed', message };
    }

    const nowResult = (await this.em.getConnection().execute(
      `SELECT clock_timestamp() AS now,
                GREATEST(0, CEIL(EXTRACT(EPOCH FROM
                  (next_attempt_at - clock_timestamp())))) AS retry_delay_seconds
         FROM inbox_messages WHERE id = ?`,
      [row.id],
      'all',
      transaction,
    )) as Array<{ now: Date; retry_delay_seconds: string | number }>;
    const now = toDate(nowResult[0]?.now);
    if (
      message.status === 'processing' &&
      message.leaseUntil &&
      message.leaseUntil.getTime() > now.getTime()
    ) {
      return { kind: 'processing', message };
    }
    const retryDelaySeconds = Number(nowResult[0]?.retry_delay_seconds);
    if (!Number.isFinite(retryDelaySeconds)) {
      throw new Error('PostgreSQL returned an invalid Inbox retry delay');
    }
    if (retryDelaySeconds > 0) {
      return { kind: 'deferred', delaySeconds: retryDelaySeconds };
    }

    await this.em.getConnection().execute(
      `UPDATE inbox_messages
       SET status = 'processing',
           processing_token = ?,
           lease_until = clock_timestamp() + (? * interval '1 millisecond'),
           receive_count = receive_count + 1,
           next_attempt_at = clock_timestamp(),
           last_error = NULL
       WHERE consumer_name = ? AND message_id = ?`,
      [leaseToken, leaseDurationMs, consumerName, messageId],
      'all',
      transaction,
    );
    const claimedRows = (await this.em.getConnection().execute(
      `SELECT id, consumer_name, message_id, payload_hash, payload,
              received_at, processed_at, status, processing_token,
              lease_until, receive_count, next_attempt_at, last_error
       FROM inbox_messages
       WHERE consumer_name = ? AND message_id = ?
       FOR UPDATE`,
      [consumerName, messageId],
      'all',
      transaction,
    )) as Array<{
      id: string;
      consumer_name: string;
      message_id: string;
      payload_hash: string;
      payload: Record<string, unknown>;
      received_at: Date | string;
      processed_at: Date | string | null;
      status: 'pending' | 'processing' | 'processed';
      processing_token: string | null;
      lease_until: Date | string | null;
      receive_count: number;
      next_attempt_at: Date | string;
      last_error: string | null;
    }>;
    if (!claimedRows[0]) {
      throw new Error(
        `Inbox message ${consumerName}/${messageId} disappeared after claim`,
      );
    }

    return {
      kind: 'claimed',
      message: this.toDomainRow(claimedRows[0]),
    };
  }

  async markProcessed(
    consumerName: string,
    messageId: string,
    leaseToken: string,
  ): Promise<boolean> {
    const transaction = this.em.getTransactionContext();
    if (!transaction) {
      throw new Error('Inbox processing confirmation requires a transaction');
    }

    const result = (await this.em.getConnection().execute(
      `UPDATE inbox_messages
       SET status = 'processed',
           processed_at = clock_timestamp(),
           processing_token = NULL,
           lease_until = NULL,
           last_error = NULL
       WHERE consumer_name = ?
         AND message_id = ?
         AND status = 'processing'
         AND processing_token = ?
       RETURNING id`,
      [consumerName, messageId, leaseToken],
      'all',
      transaction,
    )) as Array<{ id: string }>;

    return result.length === 1;
  }

  async scheduleRetry(
    consumerName: string,
    messageId: string,
    leaseToken: string,
    delaySeconds: number,
    error: string,
  ): Promise<boolean> {
    const transaction = this.em.getTransactionContext();
    if (!transaction) {
      throw new Error('Inbox retry scheduling requires a transaction');
    }
    if (
      !Number.isInteger(delaySeconds) ||
      delaySeconds < 1 ||
      delaySeconds > 43_200
    ) {
      throw new RangeError(
        'Inbox retry delay must be between 1 and 43200 seconds',
      );
    }

    const result = (await this.em.getConnection().execute(
      `UPDATE inbox_messages
       SET status = 'pending',
           processing_token = NULL,
           lease_until = NULL,
           next_attempt_at = clock_timestamp() + (? * interval '1 second'),
           last_error = ?
       WHERE consumer_name = ?
         AND message_id = ?
         AND status = 'processing'
         AND processing_token = ?
       RETURNING id`,
      [delaySeconds, error, consumerName, messageId, leaseToken],
      'all',
      transaction,
    )) as Array<{ id: string }>;

    return result.length === 1;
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
      status: entity.status,
      processingToken: entity.processingToken ?? undefined,
      leaseUntil: entity.leaseUntil ?? undefined,
      receiveCount: entity.receiveCount,
      nextAttemptAt: entity.nextAttemptAt,
      lastError: entity.lastError ?? undefined,
    };

    return InboxMessage.rehydrate(props);
  }

  private toDomainRow(row: {
    id: string;
    consumer_name: string;
    message_id: string;
    payload_hash: string;
    payload: Record<string, unknown>;
    received_at: Date | string;
    processed_at: Date | string | null;
    status: 'pending' | 'processing' | 'processed';
    processing_token: string | null;
    lease_until: Date | string | null;
    receive_count: number;
    next_attempt_at: Date | string;
    last_error: string | null;
  }): InboxMessage {
    return InboxMessage.rehydrate({
      id: row.id,
      consumerName: row.consumer_name,
      messageId: row.message_id,
      payloadHash: row.payload_hash,
      payload: row.payload as JsonObject,
      receivedAt: toDate(row.received_at),
      processedAt: row.processed_at ? toDate(row.processed_at) : undefined,
      status: row.status,
      processingToken: row.processing_token ?? undefined,
      leaseUntil: row.lease_until ? toDate(row.lease_until) : undefined,
      receiveCount: row.receive_count,
      nextAttemptAt: toDate(row.next_attempt_at),
      lastError: row.last_error ?? undefined,
    });
  }
}

function toDate(value: Date | string | undefined): Date {
  const date = value instanceof Date ? value : new Date(value ?? 'invalid');
  if (Number.isNaN(date.getTime())) {
    throw new Error('PostgreSQL returned an invalid Inbox timestamp');
  }
  return date;
}
