import { Module } from '@nestjs/common';

import { MikroOrmPersistenceModule } from '../../../../infrastructure/persistence/mikro-orm/mikro-orm-persistence.module';
import { ProcessWagerTransactionUseCase } from './process-wager-transaction.use-case';

@Module({
  imports: [MikroOrmPersistenceModule],
  providers: [ProcessWagerTransactionUseCase],
  exports: [ProcessWagerTransactionUseCase],
})
export class ProcessWagerTransactionModule {}
