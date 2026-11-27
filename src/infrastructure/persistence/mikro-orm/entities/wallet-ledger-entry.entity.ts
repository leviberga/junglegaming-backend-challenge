
import {
  Entity,
  PrimaryKey,
  Property,
  Unique,
  Index,
} from '@mikro-orm/decorators/legacy';

@Entity({ tableName: 'wallet_ledger_entries' })
@Unique({
  name: 'uq_ledger_wallet_transaction',
  properties: ['walletId', 'transactionId'],
})
@Index({
  name: 'idx_ledger_wallet_created_at',
  properties: ['walletId', 'createdAt'],
})
export class WalletLedgerEntryEntity {
  @PrimaryKey({ type: 'uuid' })
  id!: string;

  @Property({ type: 'uuid' })
  walletId!: string;

  @Property({ type: 'uuid' })
  transactionId!: string;

  @Property({ type: 'string', length: 6 })
  direction!: string;

  @Property({ type: 'string', columnType: 'numeric(19,2)' })
  amount!: string;

  @Property({ type: 'string', length: 3 })
  currency!: string;

  @Property({ type: 'string', columnType: 'numeric(19,2)' })
  balanceBefore!: string;

  @Property({ type: 'string', columnType: 'numeric(19,2)' })
  balanceAfter!: string;

  @Property({ type: Date, columnType: 'timestamptz' })
  createdAt!: Date;
}
