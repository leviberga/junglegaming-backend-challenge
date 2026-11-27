import { Module } from '@nestjs/common';

import { MikroOrmPersistenceModule } from '../../../../infrastructure/persistence/mikro-orm/mikro-orm-persistence.module';
import { OpenWalletUseCase } from './open-wallet.use-case';

@Module({
  imports: [MikroOrmPersistenceModule],
  providers: [OpenWalletUseCase],
  exports: [OpenWalletUseCase],
})
export class OpenWalletModule {}
