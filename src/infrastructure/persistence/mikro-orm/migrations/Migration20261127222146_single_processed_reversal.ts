import { Migration } from '@mikro-orm/migrations';

export class Migration20261127222146_single_processed_reversal extends Migration {
  override name = 'Migration20261127222146_single_processed_reversal';

  override up(): void | Promise<void> {
    this.addSql(`
      create unique index "uq_wager_single_processed_reversal"
      on "wager_transactions" ("reference_transaction_id")
      where "reference_transaction_id" is not null
        and "status" = 'PROCESSED'
        and "kind" in ('REFUND', 'ROLLBACK');
    `);
  }

  override down(): void | Promise<void> {
    this.addSql(`drop index "uq_wager_single_processed_reversal";`);
  }
}
