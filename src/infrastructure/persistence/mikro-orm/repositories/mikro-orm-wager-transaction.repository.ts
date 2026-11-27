import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

import type { WagerTransactionRepository } from '../../../../application/ports/repositories/wager-transaction.repository';
import { WagerTransactionKind } from '../../../../domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../../../domain/wager-transaction/wager-transaction-status';
import { Money } from '../../../../domain/shared/value-objects/money';
import { WagerTransaction } from '../../../../domain/wager-transaction/wager-transaction';
import type { WagerTransactionProps } from '../../../../domain/wager-transaction/wager-transaction-props';
import { WagerTransactionEntity } from '../entities/wager-transaction.entity';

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

  async findByWalletIdAndExternalTransactionId(
    walletId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction[]> {
    const entities = await this.em.find(WagerTransactionEntity, {
      walletId,
      externalTransactionId,
    });

    return entities.map((entity) => this.toDomain(entity));
  }

  async findByProviderIdAndIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
  ): Promise<WagerTransaction | null> {
    const entity = await this.em.findOne(WagerTransactionEntity, {
      providerId,
      idempotencyKey,
    });

    return entity ? this.toDomain(entity) : null;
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
