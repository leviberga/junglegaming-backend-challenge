
import { Migration } from '@mikro-orm/migrations';

export class Migration20261127194314 extends Migration {
  override name = 'Migration20261127194314';

  override up(): void | Promise<void> {
    // 1. Wallets
    this.addSql(`
      create table "wallets" (
        "id" uuid not null,
        "player_id" uuid not null,
        "currency" varchar(3) not null,
        "balance" numeric(19,2) not null,
        "version" int not null default 1,
        "created_at" timestamptz not null,
        "updated_at" timestamptz not null,
        primary key ("id"),
        constraint "uq_wallets_player_currency"
          unique ("player_id", "currency"),
        constraint "chk_wallets_balance_non_negative"
          check ("balance" >= 0),
        constraint "chk_wallets_version_positive"
          check ("version" >= 1),
        constraint "chk_wallets_currency"
          check ("currency" ~ '^[A-Z]{3}$')
      );
    `);

    // 2. Wager transactions
    this.addSql(`
      create table "wager_transactions" (
        "id" uuid not null,
        "provider_id" varchar(255) not null,
        "external_transaction_id" varchar(255) not null,
        "idempotency_key" varchar(255) not null,
        "payload_hash" varchar(64) not null,
        "wallet_id" uuid not null,
        "player_id" uuid not null,
        "round_id" varchar(255) not null,
        "game_id" varchar(255) not null,
        "kind" varchar(255) not null,
        "status" varchar(255) not null,
        "amount" numeric(19,2) not null,
        "currency" varchar(3) not null,
        "reference_external_transaction_id" varchar(255) null,
        "reference_transaction_id" uuid null,
        "failure_code" varchar(255) null,
        "result_balance_amount" numeric(19,2) null,
        "result_balance_currency" varchar(3) null,
        "created_at" timestamptz not null,
        "processed_at" timestamptz null,
        primary key ("id"),

        constraint "uq_wager_provider_external_transaction"
          unique ("provider_id", "external_transaction_id"),

        constraint "uq_wager_provider_idempotency_key"
          unique ("provider_id", "idempotency_key"),

        constraint "fk_wager_wallet"
          foreign key ("wallet_id")
          references "wallets" ("id")
          on delete restrict,

        constraint "fk_wager_reference_transaction"
          foreign key ("reference_transaction_id")
          references "wager_transactions" ("id")
          on delete restrict,

        constraint "chk_wager_amount_positive"
          check ("amount" > 0),

        constraint "chk_wager_currency"
          check ("currency" ~ '^[A-Z]{3}$'),

        constraint "chk_wager_kind"
          check ("kind" in (
            'OPENING',
            'BET',
            'WIN',
            'LOSS',
            'REFUND',
            'ROLLBACK'
          )),

        constraint "chk_wager_status"
          check ("status" in (
            'PENDING',
            'PENDING_REFERENCE',
            'PROCESSED',
            'REJECTED',
            'FAILED'
          )),

        constraint "chk_wager_result_balance"
          check (
            ("result_balance_amount" is null
              and "result_balance_currency" is null)
            or
            ("result_balance_amount" is not null
              and "result_balance_currency" is not null
              and "result_balance_amount" >= 0)
          )
      );
    `);

    this.addSql(`
      create index "idx_wager_wallet_created_at"
      on "wager_transactions" ("wallet_id", "created_at");
    `);

    this.addSql(`
      create index "idx_wager_reference_external"
      on "wager_transactions" (
        "provider_id",
        "reference_external_transaction_id"
      );
    `);

    // 3. Wallet ledger entries
    this.addSql(`
      create table "wallet_ledger_entries" (
        "id" uuid not null,
        "wallet_id" uuid not null,
        "transaction_id" uuid not null,
        "direction" varchar(6) not null,
        "amount" numeric(19,2) not null,
        "currency" varchar(3) not null,
        "balance_before" numeric(19,2) not null,
        "balance_after" numeric(19,2) not null,
        "created_at" timestamptz not null,
        primary key ("id"),

        constraint "uq_ledger_wallet_transaction"
          unique ("wallet_id", "transaction_id"),

        constraint "fk_ledger_wallet"
          foreign key ("wallet_id")
          references "wallets" ("id")
          on delete restrict,

        constraint "fk_ledger_transaction"
          foreign key ("transaction_id")
          references "wager_transactions" ("id")
          on delete restrict,

        constraint "chk_ledger_direction"
          check ("direction" in ('CREDIT', 'DEBIT')),

        constraint "chk_ledger_amount_positive"
          check ("amount" > 0),

        constraint "chk_ledger_balances_non_negative"
          check (
            "balance_before" >= 0
            and "balance_after" >= 0
          ),

        constraint "chk_ledger_balance_arithmetic"
          check (
            (
              "direction" = 'CREDIT'
              and "balance_after" = "balance_before" + "amount"
            )
            or
            (
              "direction" = 'DEBIT'
              and "balance_after" = "balance_before" - "amount"
            )
          ),

        constraint "chk_ledger_currency"
          check ("currency" ~ '^[A-Z]{3}$')
      );
    `);

    this.addSql(`
      create index "idx_ledger_wallet_created_at"
      on "wallet_ledger_entries" ("wallet_id", "created_at");
    `);
  }

  override down(): void | Promise<void> {
    this.addSql(`
      drop table if exists "wallet_ledger_entries";
    `);

    this.addSql(`
      drop table if exists "wager_transactions";
    `);

    this.addSql(`
      drop table if exists "wallets";
    `);
  }
}
