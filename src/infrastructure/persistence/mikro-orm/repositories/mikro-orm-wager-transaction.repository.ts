import { Inject, Injectable } from '@nestjs/common';
import { LockMode } from '@mikro-orm/core';
import { EntityManager } from '@mikro-orm/postgresql';

import type { WagerTransactionRepository } from '../../../../application/ports/repositories/wager-transaction.repository';
import type { EventContext } from '../../../../domain/messaging/events/event-context';
import { WagerTransactionKind } from '../../../../domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../../../domain/wager-transaction/wager-transaction-status';
import { Money } from '../../../../domain/shared/value-objects/money';
import { DomainError } from '../../../../domain/shared/errors/domain.error';
import { WagerTransaction } from '../../../../domain/wager-transaction/wager-transaction';
import type { WagerTransactionProps } from '../../../../domain/wager-transaction/wager-transaction-props';
import { WagerTransactionEntity } from '../entities/wager-transaction.entity';
import { MikroOrmPendingReferenceJobRepository } from './mikro-orm-pending-reference-job.repository';

@Injectable()
export class MikroOrmWagerTransactionRepository implements WagerTransactionRepository {
  constructor(
    @Inject(EntityManager)
    private readonly em: EntityManager,
  ) {}

  async findById(id: string): Promise<WagerTransaction | null> {
    const entity = await this.em.findOne(WagerTransactionEntity, { id });

    return entity ? this.toDomain(entity) : null;
  }

  async findWalletIdById(id: string): Promise<string | null> {
    const transaction = this.em.getTransactionContext();
    if (!transaction) throw new Error('Wallet lookup requires a transaction');
    const rows = (await this.em
      .getConnection()
      .execute(
        'SELECT wallet_id FROM wager_transactions WHERE id = ?',
        [id],
        'all',
        transaction,
      )) as Array<{ wallet_id: string }>;
    return rows[0]?.wallet_id ?? null;
  }

  async findByIdForUpdate(id: string): Promise<WagerTransaction | null> {
    const entity = await this.em.findOne(
      WagerTransactionEntity,
      { id },
      { lockMode: LockMode.PESSIMISTIC_WRITE, refresh: true },
    );
    return entity ? this.toDomain(entity) : null;
  }

  async createPendingReferenceJob(id: string): Promise<void> {
    await new MikroOrmPendingReferenceJobRepository(this.em).create(id);
  }

  async removePendingReferenceJob(id: string): Promise<void> {
    await new MikroOrmPendingReferenceJobRepository(this.em).remove(id);
  }

  async isPendingReferenceJobExpired(id: string): Promise<boolean> {
    const transaction = this.em.getTransactionContext();
    if (!transaction)
      throw new Error('Pending job lookup requires a transaction');
    const rows = (await this.em.getConnection().execute(
      `SELECT status, expires_at <= clock_timestamp() AS expired
       FROM wager_pending_reference_jobs
       WHERE transaction_id = ? FOR UPDATE`,
      [id],
      'all',
      transaction,
    )) as Array<{ status: string; expired: boolean }>;
    if (!rows[0]) {
      throw new DomainError(
        `Pending reference job for ${id} was not found`,
        'MISSING_PENDING_REFERENCE_JOB',
      );
    }
    return rows[0].status !== 'BLOCKED' && rows[0].expired;
  }

  async savePendingReferenceContext(
    transactionId: string,
    context: EventContext,
  ): Promise<void> {
    const transaction = this.em.getTransactionContext();
    if (!transaction)
      throw new Error('Pending context save requires a transaction');
    await this.em.getConnection().execute(
      `INSERT INTO wager_pending_reference_contexts
       (transaction_id, correlation_id, causation_id) VALUES (?, ?, ?)`,
      [transactionId, context.correlationId, context.causationId ?? null],
      'run',
      transaction,
    );
  }

  async findPendingReferenceContext(
    transactionId: string,
  ): Promise<EventContext | null> {
    const transaction = this.em.getTransactionContext();
    if (!transaction)
      throw new Error('Pending context lookup requires a transaction');
    const rows = (await this.em.getConnection().execute(
      `SELECT correlation_id, causation_id
       FROM wager_pending_reference_contexts WHERE transaction_id = ? FOR SHARE`,
      [transactionId],
      'all',
      transaction,
    )) as Array<{ correlation_id: string; causation_id: string | null }>;
    const row = rows[0];
    if (!row) return null;
    return {
      correlationId: row.correlation_id,
      ...(row.causation_id === null ? {} : { causationId: row.causation_id }),
    };
  }

  async hasConsistentPendingReferenceEvent(
    wager: WagerTransaction,
    context: EventContext,
  ): Promise<boolean> {
    const tx = this.em.getTransactionContext();
    if (!tx) throw new Error('Pending event validation requires a transaction');
    if (!wager.resultBalance || !wager.referenceExternalTransactionId)
      return false;

    const expectedPayload = {
      eventType: 'WagerTransactionPendingReference',
      aggregateId: wager.id,
      correlationId: context.correlationId,
      ...(context.causationId === undefined
        ? {}
        : { causationId: context.causationId }),
      data: {
        transactionId: wager.id,
        providerId: wager.providerId,
        externalTransactionId: wager.externalTransactionId,
        walletId: wager.walletId,
        playerId: wager.playerId,
        roundId: wager.roundId,
        gameId: wager.gameId,
        kind: wager.kind,
        money: wager.money.toJSON(),
        resultBalance: wager.resultBalance.toJSON(),
        referenceExternalTransactionId: wager.referenceExternalTransactionId,
      },
    };
    const rows = (await this.em.getConnection().execute(
      `SELECT (payload @> ?::jsonb
               AND payload->>'eventId' = event_id
               AND payload->'version' = to_jsonb(event_version)
               AND correlation_id = ?
               AND causation_id IS NOT DISTINCT FROM ?
               AND (?::text IS NOT NULL OR NOT jsonb_exists(payload, 'causationId'))) IS TRUE AS valid
       FROM outbox_messages
       WHERE aggregate_type = 'WagerTransaction'
         AND event_type = 'WagerTransactionPendingReference'
         AND aggregate_id = ?
       FOR SHARE`,
      [
        JSON.stringify(expectedPayload),
        context.correlationId,
        context.causationId ?? null,
        context.causationId ?? null,
        wager.id,
      ],
      'all',
      tx,
    )) as Array<{ valid: boolean }>;
    return rows.length === 1 && rows[0].valid;
  }

  async findByProviderIdAndExternalTransactionId(
    providerId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction | null> {
    const entity = await this.em.findOne(WagerTransactionEntity, {
      providerId,
      externalTransactionId,
    });

    return entity ? this.toDomain(entity) : null;
  }

  async findByProviderIdAndIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
  ): Promise<WagerTransaction | null> {
    const tx = this.em.getTransactionContext();
    if (!tx) throw new Error('Idempotency lookup requires a transaction');
    const rows = (await this.em.getConnection().execute(
      `SELECT transaction_id FROM wager_idempotency_keys
       WHERE provider_id = ? AND idempotency_key = ?`,
      [providerId, idempotencyKey],
      'all',
      tx,
    )) as Array<{ transaction_id: string }>;
    if (!rows[0]) return null;
    const entity = await this.em.findOne(
      WagerTransactionEntity,
      { id: rows[0].transaction_id },
      { refresh: true },
    );
    if (!entity) throw new Error('Idempotency key transaction is missing');

    return this.toDomain(entity);
  }

  async reserveIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
    transactionId: string,
  ): Promise<boolean> {
    const tx = this.em.getTransactionContext();
    if (!tx) throw new Error('Idempotency reservation requires a transaction');
    const inserted = (await this.em.getConnection().execute(
      `INSERT INTO wager_idempotency_keys (provider_id, idempotency_key, transaction_id)
       VALUES (?, ?, ?)
       ON CONFLICT (provider_id, idempotency_key) DO NOTHING
       RETURNING transaction_id`,
      [providerId, idempotencyKey, transactionId],
      'all',
      tx,
    )) as Array<{ transaction_id: string }>;
    if (inserted.length) return true;
    const existing = (await this.em.getConnection().execute(
      `SELECT transaction_id FROM wager_idempotency_keys
       WHERE provider_id = ? AND idempotency_key = ?`,
      [providerId, idempotencyKey],
      'all',
      tx,
    )) as Array<{ transaction_id: string }>;
    if (!existing[0]) {
      throw new Error('Conflicting idempotency key could not be revalidated');
    }
    return existing[0].transaction_id === transactionId;
  }

  async hasProcessedReversal(
    referenceTransactionId: string,
    kinds: readonly WagerTransactionKind[],
  ): Promise<boolean> {
    const entity = await this.em.findOne(WagerTransactionEntity, {
      referenceTransactionId,
      kind: { $in: [...kinds] },
      status: WagerTransactionStatus.PROCESSED,
    });

    return entity !== null;
  }

  async save(transaction: WagerTransaction): Promise<void> {
    let entity = await this.em.findOne(WagerTransactionEntity, {
      id: transaction.id,
    });

    const data = {
      id: transaction.id,
      providerId: transaction.providerId,
      externalTransactionId: transaction.externalTransactionId,
      idempotencyKey: transaction.idempotencyKey,
      payloadHash: transaction.payloadHash,
      walletId: transaction.walletId,
      playerId: transaction.playerId,
      roundId: transaction.roundId,
      gameId: transaction.gameId,
      kind: transaction.kind,
      status: transaction.status,
      amount: transaction.money.toJSON().amount,
      currency: transaction.money.currency,
      referenceExternalTransactionId:
        transaction.referenceExternalTransactionId,
      referenceTransactionId: transaction.referenceTransactionId,
      failureCode: transaction.failureCode,
      resultBalanceAmount: transaction.resultBalance?.toJSON().amount ?? null,
      resultBalanceCurrency: transaction.resultBalance?.currency ?? null,
      createdAt: transaction.createdAt,
      processedAt: transaction.processedAt,
    };

    if (!entity) {
      entity = this.em.create(WagerTransactionEntity, data);
    } else {
      Object.assign(entity, data);
    }

    this.em.persist(entity);
  }

  private toDomain(entity: WagerTransactionEntity): WagerTransaction {
    const hasResultBalanceAmount =
      entity.resultBalanceAmount !== undefined &&
      entity.resultBalanceAmount !== null;
    const hasResultBalanceCurrency =
      entity.resultBalanceCurrency !== undefined &&
      entity.resultBalanceCurrency !== null;

    if (hasResultBalanceAmount !== hasResultBalanceCurrency) {
      throw new Error(
        `Wager transaction ${entity.id} has an incomplete result balance snapshot`,
      );
    }

    const props: WagerTransactionProps = {
      id: entity.id,
      providerId: entity.providerId,
      externalTransactionId: entity.externalTransactionId,
      idempotencyKey: entity.idempotencyKey,
      payloadHash: entity.payloadHash,
      walletId: entity.walletId,
      playerId: entity.playerId,
      roundId: entity.roundId,
      gameId: entity.gameId,
      kind: entity.kind as WagerTransactionProps['kind'],
      status: entity.status as WagerTransactionProps['status'],
      money: Money.from({
        amount: entity.amount,
        currency: entity.currency,
      }),
      resultBalance: hasResultBalanceAmount
        ? Money.from({
            amount: entity.resultBalanceAmount!,
            currency: entity.resultBalanceCurrency!,
          })
        : undefined,
      referenceExternalTransactionId: entity.referenceExternalTransactionId,
      referenceTransactionId: entity.referenceTransactionId,
      failureCode: entity.failureCode,
      createdAt: entity.createdAt,
      processedAt: entity.processedAt,
    };

    return WagerTransaction.rehydrate(props);
  }
}
