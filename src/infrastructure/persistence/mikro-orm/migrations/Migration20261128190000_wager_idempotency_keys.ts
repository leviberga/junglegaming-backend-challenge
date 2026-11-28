import { Migration } from '@mikro-orm/migrations';

export class Migration20261128190000_wager_idempotency_keys extends Migration {
  override name = 'Migration20261128190000_wager_idempotency_keys';

  override up(): void {
    this.addSql(`
      LOCK TABLE wager_transactions IN SHARE ROW EXCLUSIVE MODE;
      DO $$
      BEGIN
        IF EXISTS (
          SELECT 1 FROM wager_transactions
          GROUP BY provider_id, idempotency_key HAVING count(*) > 1
        ) THEN
          RAISE EXCEPTION 'Cannot backfill duplicate wager idempotency keys';
        END IF;
      END $$;
      ALTER TABLE wager_transactions
        ADD CONSTRAINT uq_wager_id_provider UNIQUE (id, provider_id);
      CREATE TABLE wager_idempotency_keys (
        provider_id varchar(255) NOT NULL,
        idempotency_key varchar(255) NOT NULL,
        transaction_id uuid NOT NULL,
        CONSTRAINT pk_wager_idempotency_keys PRIMARY KEY (provider_id, idempotency_key),
        CONSTRAINT fk_wager_idempotency_transaction
          FOREIGN KEY (transaction_id, provider_id)
          REFERENCES wager_transactions (id, provider_id) ON DELETE RESTRICT
      );
      CREATE INDEX idx_wager_idempotency_transaction
        ON wager_idempotency_keys (transaction_id);
      INSERT INTO wager_idempotency_keys (provider_id, idempotency_key, transaction_id)
      SELECT provider_id, idempotency_key, id FROM wager_transactions;
      CREATE FUNCTION register_wager_original_idempotency_key() RETURNS trigger
      LANGUAGE plpgsql AS $$
      BEGIN
        INSERT INTO wager_idempotency_keys (provider_id, idempotency_key, transaction_id)
        VALUES (NEW.provider_id, NEW.idempotency_key, NEW.id);
        RETURN NEW;
      END $$;
      CREATE TRIGGER trg_wager_original_idempotency_key
      AFTER INSERT ON wager_transactions
      FOR EACH ROW EXECUTE FUNCTION register_wager_original_idempotency_key();
      CREATE FUNCTION prevent_wager_idempotency_identity_change() RETURNS trigger
      LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.provider_id IS DISTINCT FROM OLD.provider_id
           OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key THEN
          RAISE EXCEPTION 'Wager provider and original idempotency key are immutable';
        END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER trg_wager_idempotency_identity_immutable
      BEFORE UPDATE OF provider_id, idempotency_key ON wager_transactions
      FOR EACH ROW EXECUTE FUNCTION prevent_wager_idempotency_identity_change();
    `);
  }

  override down(): void {
    this.addSql(`
      LOCK TABLE wager_transactions IN SHARE ROW EXCLUSIVE MODE;
      LOCK TABLE wager_idempotency_keys IN ACCESS EXCLUSIVE MODE;
      DO $$
      BEGIN
        IF EXISTS (
          SELECT 1 FROM wager_idempotency_keys k
          JOIN wager_transactions t ON t.id = k.transaction_id
          WHERE k.provider_id <> t.provider_id OR k.idempotency_key <> t.idempotency_key
        ) THEN
          RAISE EXCEPTION 'Cannot remove idempotency aliases that have been accepted';
        END IF;
      END $$;
      DROP TRIGGER trg_wager_idempotency_identity_immutable ON wager_transactions;
      DROP FUNCTION prevent_wager_idempotency_identity_change();
      DROP TRIGGER trg_wager_original_idempotency_key ON wager_transactions;
      DROP FUNCTION register_wager_original_idempotency_key();
      DROP TABLE wager_idempotency_keys;
      ALTER TABLE wager_transactions DROP CONSTRAINT uq_wager_id_provider;
    `);
  }
}
