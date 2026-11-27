import {
  Entity,
  PrimaryKey,
  Property,
  Unique,
  Index,
} from '@mikro-orm/decorators/legacy';

@Entity({ tableName: 'wager_transactions' })
@Unique({
  name: 'uq_wager_provider_external_transaction',
  properties: ['providerId', 'externalTransactionId'],
})
@Unique({
  name: 'uq_wager_provider_idempotency_key',
  properties: ['providerId', 'idempotencyKey'],
})
@Unique({
  name: 'uq_wager_single_processed_reversal',
  properties: ['referenceTransactionId'],
  where:
    '"reference_transaction_id" is not null and "status" = \'PROCESSED\' and "kind" in (\'REFUND\', \'ROLLBACK\')',
})
@Index({
  name: 'idx_wager_reference_external',
  properties: ['providerId', 'referenceExternalTransactionId'],
})
@Index({
  name: 'idx_wager_wallet_created_at',
  properties: ['walletId', 'createdAt'],
})
export class WagerTransactionEntity {
  @PrimaryKey({ type: 'uuid' })
  id!: string;

  @Property({ type: 'string' })
  providerId!: string;

  @Property({ type: 'string' })
  externalTransactionId!: string;

  @Property({ type: 'string' })
  idempotencyKey!: string;

  @Property({ type: 'string', length: 64 })
  payloadHash!: string;

  @Property({ type: 'uuid' })
  walletId!: string;

  @Property({ type: 'uuid' })
  playerId!: string;

  @Property({ type: 'string' })
  roundId!: string;

  @Property({ type: 'string' })
  gameId!: string;

  @Property({ type: 'string' })
  kind!: string;

  @Property({ type: 'string' })
  status!: string;

  @Property({ type: 'string', columnType: 'numeric(19,2)' })
  amount!: string;

  @Property({ type: 'string', length: 3 })
  currency!: string;

  @Property({ type: 'string', nullable: true })
  referenceExternalTransactionId?: string;

  @Property({ type: 'uuid', nullable: true })
  referenceTransactionId?: string;

  @Property({ type: 'string', nullable: true })
  failureCode?: string;

  @Property({
    type: 'string',
    columnType: 'numeric(19,2)',
    nullable: true,
  })
  resultBalanceAmount?: string;

  @Property({ type: 'string', length: 3, nullable: true })
  resultBalanceCurrency?: string;

  @Property({ type: Date, columnType: 'timestamptz' })
  createdAt!: Date;

  @Property({ type: Date, columnType: 'timestamptz', nullable: true })
  processedAt?: Date;
}
