import { Migration } from '@mikro-orm/migrations';

export class Migration20261127225256_inbox_outbox_persistence extends Migration {
  override name = 'Migration20261127225256_inbox_outbox_persistence';

  override up(): void | Promise<void> {
    this.addSql(
      `create table "inbox_messages" ("id" uuid not null, "consumer_name" varchar(255) not null, "message_id" varchar(255) not null, "payload_hash" varchar(64) not null, "payload" jsonb not null, "received_at" timestamptz not null, "processed_at" timestamptz null, primary key ("id"));`,
    );
    this.addSql(
      `create index "idx_inbox_unprocessed" on "inbox_messages" ("received_at") where "processed_at" IS NULL;`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "uq_inbox_consumer_message" unique ("consumer_name", "message_id");`,
    );

    this.addSql(
      `create table "outbox_messages" ("id" uuid not null, "event_id" varchar(255) not null, "event_type" varchar(255) not null, "event_version" int not null, "aggregate_type" varchar(255) not null, "aggregate_id" varchar(255) not null, "payload" jsonb not null, "correlation_id" varchar(255) null, "causation_id" varchar(255) null, "occurred_at" timestamptz not null, "created_at" timestamptz not null, "attempts" int not null default 0, "next_attempt_at" timestamptz not null, "published_at" timestamptz null, "lease_token" uuid null, "lease_until" timestamptz null, "last_error" text null, primary key ("id"));`,
    );
    this.addSql(
      `create index "idx_outbox_due_unpublished" on "outbox_messages" ("next_attempt_at", "lease_until", "created_at", "id") where "published_at" IS NULL;`,
    );
    this.addSql(
      `alter table "outbox_messages" add constraint "uq_outbox_event_id" unique ("event_id");`,
    );

    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_processed_after_received" check (processed_at IS NULL OR processed_at >= received_at);`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_payload_object" check (jsonb_typeof(payload) = 'object');`,
    );
    this.addSql(
      `alter table "inbox_messages" add constraint "chk_inbox_payload_hash" check ("payload_hash" ~ '^[a-f0-9]{64}$');`,
    );

    this.addSql(
      `alter table "outbox_messages" add constraint "chk_outbox_published_without_lease" check (published_at IS NULL OR (lease_token IS NULL AND lease_until IS NULL));`,
    );
    this.addSql(
      `alter table "outbox_messages" add constraint "chk_outbox_lease_pair" check ((lease_token IS NULL AND lease_until IS NULL) OR (lease_token IS NOT NULL AND lease_until IS NOT NULL));`,
    );
    this.addSql(
      `alter table "outbox_messages" add constraint "chk_outbox_payload_object" check (jsonb_typeof(payload) = 'object');`,
    );
    this.addSql(
      `alter table "outbox_messages" add constraint "chk_outbox_attempts" check (attempts >= 0);`,
    );
    this.addSql(
      `alter table "outbox_messages" add constraint "chk_outbox_event_version" check (event_version > 0);`,
    );
  }

  override down(): void | Promise<void> {
    this.addSql(`drop table if exists "inbox_messages";`);
    this.addSql(`drop table if exists "outbox_messages";`);
  }
}
