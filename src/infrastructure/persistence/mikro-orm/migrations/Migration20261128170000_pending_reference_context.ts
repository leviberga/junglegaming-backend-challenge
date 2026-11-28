import { Migration } from '@mikro-orm/migrations';

export class Migration20261128170000_pending_reference_context extends Migration {
  override name = 'Migration20261128170000_pending_reference_context';

  override up(): void {
    this.addSql(`
      create table "wager_pending_reference_contexts" (
        "transaction_id" uuid primary key references "wager_transactions" ("id") on delete cascade,
        "correlation_id" varchar(255) not null,
        "causation_id" varchar(255) null,
        constraint "chk_pending_context_correlation" check (length(trim("correlation_id")) > 0),
        constraint "chk_pending_context_causation" check ("causation_id" is null or length(trim("causation_id")) > 0)
      );
    `);
    this.addSql(`
      insert into "wager_pending_reference_contexts" ("transaction_id", "correlation_id", "causation_id")
      select t.id, e.correlation_id, e.causation_id
      from "wager_transactions" t
      join (
        select aggregate_id, correlation_id, causation_id,
               count(*) over (partition by aggregate_id) as event_count
        from "outbox_messages"
        where aggregate_type = 'WagerTransaction'
          and event_type = 'WagerTransactionPendingReference'
      ) e on e.aggregate_id = t.id::text and e.event_count = 1
      where t.status = 'PENDING_REFERENCE'
        and e.correlation_id is not null and length(trim(e.correlation_id)) > 0
        and (e.causation_id is null or length(trim(e.causation_id)) > 0);
    `);
  }

  override down(): void {
    this.addSql('drop table "wager_pending_reference_contexts";');
  }
}
