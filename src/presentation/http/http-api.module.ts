import { Module } from '@nestjs/common';
import { APP_INTERCEPTOR } from '@nestjs/core';

import { OpenWalletModule } from '../../application/use-cases/wallet/open-wallet/open-wallet.module';
import { ProcessWagerTransactionModule } from '../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.module';
import { ReconcileWalletUseCase } from '../../application/use-cases/wallet/reconcile-wallet.use-case';
import { MikroOrmPersistenceModule } from '../../infrastructure/persistence/mikro-orm/mikro-orm-persistence.module';
import { MikroOrmLedgerPageRepository } from '../../infrastructure/persistence/mikro-orm/repositories/mikro-orm-ledger-page.repository';
import { HttpErrorFilter } from './http-error.filter';
import { WalletController } from './wallet.controller';
import { WagerTransactionController } from './wager-transaction.controller';
import { HttpLoggingInterceptor } from './http-logging.interceptor';

@Module({
  imports: [
    MikroOrmPersistenceModule,
    OpenWalletModule,
    ProcessWagerTransactionModule,
  ],
  controllers: [WalletController, WagerTransactionController],
  providers: [
    ReconcileWalletUseCase,
    MikroOrmLedgerPageRepository,
    HttpErrorFilter,
    { provide: APP_INTERCEPTOR, useClass: HttpLoggingInterceptor },
  ],
})
export class HttpApiModule {}
