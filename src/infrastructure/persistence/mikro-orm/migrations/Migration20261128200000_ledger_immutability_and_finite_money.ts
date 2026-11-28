import { Migration } from '@mikro-orm/migrations';

export class Migration20261128200000_ledger_immutability_and_finite_money extends Migration {
  override name =
    'Migration20261128200000_ledger_immutability_and_finite_money';

  override up(): void {
    const applicationRole = process.env.DB_USER?.trim();
    if (!applicationRole || applicationRole.includes('\0')) {
      throw new Error('DB_USER must identify the application PostgreSQL role');
    }
    const roleHex = Buffer.from(applicationRole, 'utf8').toString('hex');

    this.addSql(`
      LOCK TABLE wallets, wager_transactions, wallet_ledger_entries
        IN SHARE ROW EXCLUSIVE MODE;
      DO $$
      BEGIN
        IF EXISTS (SELECT 1 FROM wallets
          WHERE balance IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)) THEN
          RAISE EXCEPTION 'Cannot protect wallets: non-finite balance exists';
        END IF;
        IF EXISTS (SELECT 1 FROM wager_transactions
          WHERE amount IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
             OR result_balance_amount IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)) THEN
          RAISE EXCEPTION 'Cannot protect wager transactions: non-finite amount exists';
        END IF;
        IF EXISTS (SELECT 1 FROM wallet_ledger_entries
          WHERE amount IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
             OR balance_before IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)
             OR balance_after IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)) THEN
          RAISE EXCEPTION 'Cannot protect ledger: non-finite amount or balance exists';
        END IF;
      END $$;
      ALTER TABLE wallets ADD CONSTRAINT chk_wallets_balance_finite
        CHECK (balance NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric));
      ALTER TABLE wager_transactions
        ADD CONSTRAINT chk_wager_amount_finite
          CHECK (amount NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
        ADD CONSTRAINT chk_wager_result_balance_finite
          CHECK (result_balance_amount NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric));
      ALTER TABLE wallet_ledger_entries
        ADD CONSTRAINT chk_ledger_amount_finite
          CHECK (amount NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
        ADD CONSTRAINT chk_ledger_balance_before_finite
          CHECK (balance_before NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
        ADD CONSTRAINT chk_ledger_balance_after_finite
          CHECK (balance_after NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric));
      CREATE FUNCTION reject_wallet_ledger_mutation() RETURNS trigger
      LANGUAGE plpgsql AS $$
      BEGIN
        RAISE EXCEPTION 'wallet ledger is append-only'
          USING ERRCODE = '55000';
      END $$;
      CREATE TRIGGER trg_wallet_ledger_append_only
        BEFORE UPDATE OR DELETE ON wallet_ledger_entries
        FOR EACH ROW EXECUTE FUNCTION reject_wallet_ledger_mutation();
      CREATE TRIGGER trg_wallet_ledger_no_truncate
        BEFORE TRUNCATE ON wallet_ledger_entries
        FOR EACH STATEMENT EXECUTE FUNCTION reject_wallet_ledger_mutation();
      REVOKE UPDATE, DELETE, TRUNCATE ON wallet_ledger_entries FROM PUBLIC;
      DO $$
      DECLARE app_role text := convert_from(decode('${roleHex}', 'hex'), 'UTF8');
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = app_role) THEN
          RAISE EXCEPTION 'Application PostgreSQL role % does not exist', app_role;
        END IF;
        EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON TABLE %I.%I FROM %I',
          current_schema(), 'wallet_ledger_entries', app_role);
      END $$;
    `);
  }

  override down(): void {
    this.addSql(`
      DROP TRIGGER trg_wallet_ledger_no_truncate ON wallet_ledger_entries;
      DROP TRIGGER trg_wallet_ledger_append_only ON wallet_ledger_entries;
      DROP FUNCTION reject_wallet_ledger_mutation();
      ALTER TABLE wallet_ledger_entries
        DROP CONSTRAINT chk_ledger_amount_finite,
        DROP CONSTRAINT chk_ledger_balance_before_finite,
        DROP CONSTRAINT chk_ledger_balance_after_finite;
      ALTER TABLE wager_transactions
        DROP CONSTRAINT chk_wager_amount_finite,
        DROP CONSTRAINT chk_wager_result_balance_finite;
      ALTER TABLE wallets DROP CONSTRAINT chk_wallets_balance_finite;
    `);
  }
}
