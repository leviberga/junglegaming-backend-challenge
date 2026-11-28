import { ConsoleLogger, Inject, Injectable, Optional } from '@nestjs/common';
import Decimal from 'decimal.js';

import { WalletNotFoundError } from '../../errors/wallet-not-found.error';
import {
  TRANSACTION_MANAGER,
  WALLET_LEDGER_REPOSITORY,
  WALLET_REPOSITORY,
} from '../../ports/repositories/repository.tokens';
import type { WalletLedgerRepository } from '../../ports/repositories/wallet-ledger.repository';
import type { WalletRepository } from '../../ports/repositories/wallet.repository';
import type { TransactionManager } from '../../ports/transaction-manager';
import { MetricsService } from '../../../observability/metrics.service';

const ReconciliationDecimal = Decimal.clone({ precision: 40 });

@Injectable()
export class ReconcileWalletUseCase {
  private readonly logger = new ConsoleLogger({
    context: ReconcileWalletUseCase.name,
    json: true,
  });

  constructor(
    @Inject(WALLET_REPOSITORY) private readonly wallets: WalletRepository,
    @Inject(WALLET_LEDGER_REPOSITORY)
    private readonly ledger: WalletLedgerRepository,
    @Inject(TRANSACTION_MANAGER)
    private readonly transactionManager: TransactionManager,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  async execute(walletId: string, correlationId?: string) {
    const result = await this.transactionManager.runInTransaction(async () => {
      const wallet = await this.wallets.findByIdForUpdate(walletId);
      if (!wallet) throw new WalletNotFoundError(walletId);
      const entries = await this.ledger.findByWalletId(walletId);
      let calculated = new ReconciliationDecimal(0);
      for (const entry of entries) {
        if (entry.money.currency !== wallet.currency) {
          throw new Error('Ledger entry currency does not match wallet');
        }
        const amount = new ReconciliationDecimal(entry.money.toJSON().amount);
        if (entry.direction === 'CREDIT') calculated = calculated.plus(amount);
        else if (entry.direction === 'DEBIT')
          calculated = calculated.minus(amount);
        else throw new Error('Ledger entry has an invalid direction');
      }
      const storedBalance = wallet.balance.toJSON();
      const difference = new ReconciliationDecimal(storedBalance.amount).minus(
        calculated,
      );
      return {
        walletId,
        storedBalance,
        calculatedBalance: {
          amount: calculated.toFixed(2),
          currency: wallet.currency,
        },
        difference: {
          amount: difference.toFixed(2),
          currency: wallet.currency,
        },
        consistent: difference.isZero(),
        checkedEntries: entries.length,
      };
    });

    if (!result.consistent) {
      this.metrics?.divergence();
      this.logger.warn({
        event: 'wallet.reconciliation.divergence',
        walletId,
        checkedEntries: result.checkedEntries,
        ...(correlationId ? { correlationId } : {}),
      });
    }
    return result;
  }
}
