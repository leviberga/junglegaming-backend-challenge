import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { MikroOrmModule } from '@mikro-orm/nestjs';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';

import { AppController } from './app.controller';
import { AppService } from './app.service';
import { HealthModule } from './health/health.module';
import { OpenWalletModule } from './application/use-cases/wallet/open-wallet/open-wallet.module';
import { ProcessWagerTransactionModule } from './application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.module';
import { OutboxWorkerModule } from './infrastructure/messaging/outbox/outbox-worker.module';
import { SqsMessagingModule } from './infrastructure/messaging/sqs/sqs-messaging.module';
import { PendingReferenceWorkerModule } from './infrastructure/persistence/mikro-orm/pending-reference-worker.module';
import { HttpApiModule } from './presentation/http/http-api.module';
import { MetricsModule } from './observability/metrics.module';

import { WalletEntity } from './infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { WalletLedgerEntryEntity } from './infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from './infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { InboxMessageEntity } from './infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from './infrastructure/persistence/mikro-orm/entities/outbox-message.entity';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
    }),

    MikroOrmModule.forRootAsync({
      driver: PostgreSqlDriver,
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => ({
        host: configService.getOrThrow<string>('DB_HOST'),
        port: Number(configService.getOrThrow<string>('DB_PORT')),
        dbName: configService.getOrThrow<string>('DB_NAME'),
        user: configService.getOrThrow<string>('DB_USER'),
        password: configService.getOrThrow<string>('DB_PASSWORD'),

        entities: [
          WalletEntity,
          WalletLedgerEntryEntity,
          WagerTransactionEntity,
          InboxMessageEntity,
          OutboxMessageEntity,
        ],
        metadataProvider: ReflectMetadataProvider,
      }),
    }),

    MetricsModule,
    HealthModule,
    OpenWalletModule,
    ProcessWagerTransactionModule,
    OutboxWorkerModule,
    SqsMessagingModule,
    PendingReferenceWorkerModule,
    HttpApiModule,
  ],
  controllers: [AppController],
  providers: [AppService],
})
export class AppModule {}
