import 'dotenv/config';

import { defineConfig } from '@mikro-orm/postgresql';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';

import { WalletEntity } from './src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { WalletLedgerEntryEntity } from './src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from './src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { InboxMessageEntity } from './src/infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from './src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';

export default defineConfig({
  host: process.env.DB_HOST,
  port: Number(process.env.DB_PORT ?? 5432),
  dbName: process.env.DB_NAME,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,

  entities: [
    WalletEntity,
    WalletLedgerEntryEntity,
    WagerTransactionEntity,
    InboxMessageEntity,
    OutboxMessageEntity,
  ],

  metadataProvider: ReflectMetadataProvider,

  migrations: {
    path: './dist/infrastructure/persistence/mikro-orm/migrations',
    pathTs: './src/infrastructure/persistence/mikro-orm/migrations',
    glob: '!(*.d).{js,ts}',
    snapshotOnMigrate: false,
  },
});
