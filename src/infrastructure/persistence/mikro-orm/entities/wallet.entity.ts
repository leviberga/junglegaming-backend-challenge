
import {
  Entity,
  PrimaryKey,
  Property,
  Unique,
} from '@mikro-orm/decorators/legacy';

@Entity({ tableName: 'wallets' })
@Unique({
  name: 'uq_wallets_player_currency',
  properties: ['playerId', 'currency'],
})
export class WalletEntity {
  @PrimaryKey({ type: 'uuid' })
  id!: string;

  @Property({ type: 'uuid' })
  playerId!: string;

  @Property({ type: 'string', length: 3 })
  currency!: string;

  @Property({ type: 'string', columnType: 'numeric(19,2)' })
  balance!: string;

  @Property({ type: 'integer', default: 1 })
  version!: number;

  @Property({ type: Date, columnType: 'timestamptz' })
  createdAt!: Date;

  @Property({ type: Date, columnType: 'timestamptz' })
  updatedAt!: Date;
}
