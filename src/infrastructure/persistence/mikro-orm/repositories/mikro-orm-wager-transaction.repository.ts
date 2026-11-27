import { Injectable } from '@nestjs/common';
import { InjectEntityManager } from '@mikro-orm/nestjs';
import { EntityManager } from '@mikro-orm/postgresql';

import type { WagerTransactionRepository } from '../../../../application/ports/repositories/wager-transaction.repository';
import { Money } from '../../../../domain/shared/value-objects/money';
import { WagerTransaction } from '../../../../domain/wager-transaction/wager-transaction';
import type { WagerTransactionProps } from '../../../../domain/wager-transaction/wager-transaction-props';
import { WagerTransactionEntity } from '../entities/wager-transaction.entity';

@Injectable()
export class MikroOrmWagerTransactionRepository
  implements WagerTransactionRepository
{
  constructor(
    @InjectEntityManager('default')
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
      referenceExternalTransactionId:
        entity.referenceExternalTransactionId,
      referenceTransactionId: entity.referenceTransactionId,
      failureCode: entity.failureCode,
      createdAt: entity.createdAt,
      processedAt: entity.processedAt,
    };

    return WagerTransaction.rehydrate(props);
  }
}