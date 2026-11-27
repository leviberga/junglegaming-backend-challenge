import { Module } from '@nestjs/common';

import {
  WALLET_REPOSITORY,
  WALLET_LEDGER_REPOSITORY,
  WAGER_TRANSACTION_REPOSITORY,
} from '../../../application/ports/repositories/repository.tokens';

import { MikroOrmWalletRepository } from './repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from './repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from './repositories/mikro-orm-wager-transaction.repository';

@Module({
  providers: [
    MikroOrmWalletRepository,
    MikroOrmWalletLedgerRepository,
    MikroOrmWagerTransactionRepository,
    {
      provide: WALLET_REPOSITORY,
      useExisting: MikroOrmWalletRepository,
    },
    {
      provide: WALLET_LEDGER_REPOSITORY,
      useExisting: MikroOrmWalletLedgerRepository,
    },
    {
      provide: WAGER_TRANSACTION_REPOSITORY,
      useExisting: MikroOrmWagerTransactionRepository,
    },
  ],
  exports: [
    WALLET_REPOSITORY,
    WALLET_LEDGER_REPOSITORY,
    WAGER_TRANSACTION_REPOSITORY,
  ],
})
export class MikroOrmPersistenceModule {}