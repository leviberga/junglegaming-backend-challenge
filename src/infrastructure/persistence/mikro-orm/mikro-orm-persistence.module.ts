import { Module } from '@nestjs/common';

import {
  WALLET_REPOSITORY,
  WALLET_LEDGER_REPOSITORY,
  WAGER_TRANSACTION_REPOSITORY,
  INBOX_REPOSITORY,
  OUTBOX_REPOSITORY,
  TRANSACTION_MANAGER,
} from '../../../application/ports/repositories/repository.tokens';

import { MikroOrmWalletRepository } from './repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from './repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from './repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmInboxRepository } from './repositories/mikro-orm-inbox.repository';
import { MikroOrmOutboxRepository } from './repositories/mikro-orm-outbox.repository';
import { MikroOrmTransactionManager } from './mikro-orm-transaction-manager';

@Module({
  providers: [
    MikroOrmWalletRepository,
    MikroOrmWalletLedgerRepository,
    MikroOrmWagerTransactionRepository,
    MikroOrmInboxRepository,
    MikroOrmOutboxRepository,
    MikroOrmTransactionManager,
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
    {
      provide: INBOX_REPOSITORY,
      useExisting: MikroOrmInboxRepository,
    },
    {
      provide: OUTBOX_REPOSITORY,
      useExisting: MikroOrmOutboxRepository,
    },
    {
      provide: TRANSACTION_MANAGER,
      useExisting: MikroOrmTransactionManager,
    },
  ],
  exports: [
    WALLET_REPOSITORY,
    WALLET_LEDGER_REPOSITORY,
    WAGER_TRANSACTION_REPOSITORY,
    INBOX_REPOSITORY,
    OUTBOX_REPOSITORY,
    TRANSACTION_MANAGER,
  ],
})
export class MikroOrmPersistenceModule {}
