import { Injectable } from '@nestjs/common';
import { InjectEntityManager } from '@mikro-orm/nestjs';
import { EntityManager } from '@mikro-orm/postgresql';

import type { WalletLedgerRepository } from '../../../../application/ports/repositories/wallet-ledger.repository';
import { Money } from '../../../../domain/shared/value-objects/money';
import { WalletLedgerEntry } from '../../../../domain/wallet/wallet-ledger-entry';
import { WalletLedgerEntryEntity } from '../entities/wallet-ledger-entry.entity';

@Injectable()
export class MikroOrmWalletLedgerRepository
  implements WalletLedgerRepository
{
  constructor(
    @InjectEntityManager('default')
    private readonly em: EntityManager,
  ) {}

  async findByWalletId(walletId: string): Promise<WalletLedgerEntry[]> {
    const entities = await this.em.find(
      WalletLedgerEntryEntity,
      { walletId },
      {
        orderBy: {
          createdAt: 'ASC',
          id: 'ASC',
        },
      },
    );

    return entities.map((entity) => this.toDomain(entity));
  }

  async save(entry: WalletLedgerEntry): Promise<void> {
    const entity = this.em.create(WalletLedgerEntryEntity, {
      id: entry.id,
      walletId: entry.walletId,
      transactionId: entry.transactionId,
      direction: entry.direction,
      amount: entry.money.toJSON().amount,
      currency: entry.money.currency,
      balanceBefore: entry.balanceBefore.toJSON().amount,
      balanceAfter: entry.balanceAfter.toJSON().amount,
      createdAt: entry.createdAt,
    });

    this.em.persist(entity);
  }

  private toDomain(entity: WalletLedgerEntryEntity): WalletLedgerEntry {
    return WalletLedgerEntry.rehydrate({
      id: entity.id,
      walletId: entity.walletId,
      transactionId: entity.transactionId,
      direction: entity.direction as 'CREDIT' | 'DEBIT',
      money: Money.from({
        amount: entity.amount,
        currency: entity.currency,
      }),
      balanceBefore: Money.from({
        amount: entity.balanceBefore,
        currency: entity.currency,
      }),
      balanceAfter: Money.from({
        amount: entity.balanceAfter,
        currency: entity.currency,
      }),
      createdAt: entity.createdAt,
    });
  }
}