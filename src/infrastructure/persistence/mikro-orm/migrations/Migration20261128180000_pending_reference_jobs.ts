import { Migration } from '@mikro-orm/migrations';

export class Migration20261128180000_pending_reference_jobs extends Migration {
  override name = 'Migration20261128180000_pending_reference_jobs';

  override up(): void {
    this.addSql(`
      create table "wager_pending_reference_jobs" (
        "transaction_id" uuid primary key references "wager_transactions" ("id") on delete cascade,
        "job_id" uuid not null unique default gen_random_uuid(),
        "enqueued_at" timestamptz not null,
        "next_attempt_at" timestamptz not null,
        "expires_at" timestamptz not null,
        "missing_attempts" integer not null default 0,
        "error_attempts" integer not null default 0,
        "revision" integer not null default 0,
        "last_attempt_at" timestamptz null,
        "last_error" text null,
        "status" varchar(7) not null,
        "lease_until" timestamptz null,
        "blocked_reason" text null,
        "blocked_at" timestamptz null,
        constraint "chk_pending_job_counters" check (missing_attempts >= 0 and error_attempts >= 0 and revision >= 0),
        constraint "chk_pending_job_state" check (
          (status = 'READY' and lease_until is null and blocked_reason is null and blocked_at is null)
          or (status = 'RUNNING' and lease_until is not null and blocked_reason is null and blocked_at is null)
          or (status = 'BLOCKED' and lease_until is null and blocked_reason is not null
              and length(trim(blocked_reason)) > 0 and blocked_at is not null)
        )
      );
    `);
    this.addSql(`
      create function "prevent_pending_reference_job_id_change"() returns trigger
      language plpgsql as $$
      begin
        if new.job_id is distinct from old.job_id then
          raise exception 'pending reference job_id is immutable';
        end if;
        return new;
      end;
      $$;
      create trigger "trg_pending_reference_job_id_immutable"
      before update of job_id on "wager_pending_reference_jobs"
      for each row execute function "prevent_pending_reference_job_id_change"();
    `);
    this.addSql(`
      create index "idx_pending_job_ready" on "wager_pending_reference_jobs" ("next_attempt_at", "transaction_id") where status = 'READY';
      create index "idx_pending_job_running" on "wager_pending_reference_jobs" ("lease_until", "transaction_id") where status = 'RUNNING';
      create index "idx_wager_wallet_id" on "wager_transactions" ("wallet_id", "id");
    `);
    this.addSql(`
      with migration_time as materialized (select clock_timestamp() as now)
      insert into "wager_pending_reference_jobs"
        (transaction_id, job_id, enqueued_at, next_attempt_at, expires_at, status, blocked_reason, blocked_at)
      select t.id, gen_random_uuid(), migration_time.now, migration_time.now,
             migration_time.now + interval '24 hours',
             case when c.transaction_id is null then 'BLOCKED' else 'READY' end,
             case when c.transaction_id is null then 'MISSING_PENDING_REFERENCE_CONTEXT' else null end,
             case when c.transaction_id is null then migration_time.now else null end
      from "wager_transactions" t
      cross join migration_time
      left join "wager_pending_reference_contexts" c on c.transaction_id = t.id
      where t.status = 'PENDING_REFERENCE';
    `);
  }

  override down(): void {
    this.addSql('drop table "wager_pending_reference_jobs";');
    this.addSql('drop function "prevent_pending_reference_job_id_change"();');
    this.addSql('drop index "idx_wager_wallet_id";');
  }
}
