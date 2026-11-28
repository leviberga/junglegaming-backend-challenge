import { Migration } from '@mikro-orm/migrations';

export class Migration20261128141135_sqs_inbox_processing extends Migration {
  override name = 'Migration20261128141135_sqs_inbox_processing';

  override up(): void | Promise<void> {
    this.addSql(
      `alter table "inbox_messages" add column "status" varchar(20) not null default 'pending';`,
    );
    this.addSql(
      `alter table "inbox_messages" add column "processing_token" uuid null;`,
    );
    this.addSql(
      `alter table "inbox_messages" add column "lease_until" timestamptz null;`,
    );
    this.addSql(
      `alter table "inbox_messages" add column "receive_count" int not null default 0;`,
    );
    this.addSql(
      `alter table "inbox_messages" add column "next_attempt_at" timestamptz not null default clock_timestamp();`,
    );
    this.addSql(
      `alter table "inbox_messages" add column "last_error" text null;`,
    );
    this.addSql(
      `update "inbox_messages" set "status" = 'processed', "next_attempt_at" = coalesce("processed_at", "received_at") where "processed_at" is not null;`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_status" check ("status" in ('pending', 'processing', 'processed'));`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_processing_pair" check (("status" != 'processing') or ("processing_token" is not null and "lease_until" is not null));`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_processed_status" check (("status" = 'processed') = ("processed_at" is not null));`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_receive_count" check ("receive_count" >= 0);`,
    );
    this.addSql(
      `create index "idx_inbox_processing_lease" on "inbox_messages" ("lease_until") where "status" = 'processing';`,
    );
  }

  override down(): void | Promise<void> {
    this.addSql(`drop index if exists "idx_inbox_processing_lease";`);
    this.addSql(
      `alter table "inbox_messages" drop constraint if exists "chk_inbox_receive_count";`,
    );
    this.addSql(
      `alter table "inbox_messages" drop constraint if exists "chk_inbox_processed_status";`,
    );
    this.addSql(
      `alter table "inbox_messages" drop constraint if exists "chk_inbox_processing_pair";`,
    );
    this.addSql(
      `alter table "inbox_messages" drop constraint if exists "chk_inbox_status";`,
    );
    this.addSql(`alter table "inbox_messages" drop column "last_error";`);
    this.addSql(`alter table "inbox_messages" drop column "next_attempt_at";`);
    this.addSql(`alter table "inbox_messages" drop column "receive_count";`);
    this.addSql(`alter table "inbox_messages" drop column "lease_until";`);
    this.addSql(`alter table "inbox_messages" drop column "processing_token";`);
    this.addSql(`alter table "inbox_messages" drop column "status";`);
  }
}
