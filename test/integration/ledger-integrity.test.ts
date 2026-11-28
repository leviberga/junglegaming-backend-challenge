import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import type { EntityManager } from '@mikro-orm/postgresql';

import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { Migration20261128200000_ledger_immutability_and_finite_money } from '../../src/infrastructure/persistence/mikro-orm/migrations/Migration20261128200000_ledger_immutability_and_finite_money';
import { readOptionalIntegrationDatabaseConfig } from './helpers/integration-database';
import { deleteTestLedgerEntries } from './helpers/ledger-cleanup';

const config = readOptionalIntegrationDatabaseConfig();
const rollbackMessage = 'rollback ledger integrity fixture';

describe.skipIf(!config)('PostgreSQL ledger and monetary integrity', () => {
  let orm: MikroORM;

  beforeAll(async () => {
    if (!config) throw new Error('Integration database configuration required');
    orm = await MikroORM.init({
      driver: PostgreSqlDriver,
      host: config.host,
      port: config.port,
      dbName: config.databaseName,
      user: config.user,
      password: config.password,
      entities: [
        WalletEntity,
        WalletLedgerEntryEntity,
        WagerTransactionEntity,
        OutboxMessageEntity,
      ],
      metadataProvider: ReflectMetadataProvider,
    });
  });

  afterAll(async () => {
    await orm?.close();
  });

  it('blocks direct mutation as the configured application role and preserves INSERT', async () => {
    await rollbackFixture(orm, async (em) => {
      const { ledgerId } = await insertFixture(em);
      const identity = await query(
        em,
        `
        SELECT current_user AS role, session_user AS session_role,
          r.rolsuper, pg_get_userbyid(c.relowner) AS owner
        FROM pg_roles r JOIN pg_class c ON c.oid = 'public.wallet_ledger_entries'::regclass
        WHERE r.rolname = current_user
      `,
      );
      expect(identity[0]?.role).toBe(config?.user);
      expect(identity[0]?.session_role).toBe(config?.user);

      for (const sql of [
        'UPDATE wallet_ledger_entries SET amount = 2 WHERE id = ?',
        'DELETE FROM wallet_ledger_entries WHERE id = ?',
      ]) {
        expect(await rejectedStatement(em, sql, [ledgerId])).toContain(
          'wallet ledger is append-only',
        );
      }
      expect(
        await rejectedStatement(em, 'TRUNCATE wallet_ledger_entries', []),
      ).toContain('wallet ledger is append-only');
      const rows = await query(
        em,
        'SELECT amount::text, balance_before::text, balance_after::text FROM wallet_ledger_entries WHERE id = ?',
        [ledgerId],
      );
      expect(rows).toEqual([
        { amount: '1.00', balance_before: '0.00', balance_after: '1.00' },
      ]);
    });
  });

  it('enforces privileges and the trigger for a non-owner, non-superuser role', async () => {
    await rollbackFixture(orm, async (em) => {
      const { walletId, ledgerId } = await insertFixture(em);
      const role = `ledger_test_${randomUUID().replace(/-/g, '')}`;
      await query(em, `CREATE ROLE "${role}" NOLOGIN NOSUPERUSER`);
      await query(em, `GRANT USAGE ON SCHEMA public TO "${role}"`);
      await query(
        em,
        `GRANT SELECT, INSERT ON public.wallet_ledger_entries TO "${role}"`,
      );
      await query(em, `SET LOCAL ROLE "${role}"`);
      const identity = await query(
        em,
        `
        SELECT current_user AS role, r.rolsuper,
          pg_get_userbyid(c.relowner) AS owner,
          has_table_privilege(current_user, c.oid, 'UPDATE') AS can_update,
          has_table_privilege(current_user, c.oid, 'DELETE') AS can_delete
        FROM pg_roles r JOIN pg_class c ON c.oid = 'public.wallet_ledger_entries'::regclass
        WHERE r.rolname = current_user
      `,
      );
      expect(identity[0]?.role).toBe(role);
      expect(identity[0]?.rolsuper).toBe(false);
      expect(identity[0]?.owner).not.toBe(role);
      expect(identity[0]?.can_update).toBe(false);
      expect(identity[0]?.can_delete).toBe(false);
      for (const sql of [
        'UPDATE wallet_ledger_entries SET amount = 2 WHERE id = ?',
        'DELETE FROM wallet_ledger_entries WHERE id = ?',
      ]) {
        expect(await rejectedStatement(em, sql, [ledgerId])).toContain(
          'permission denied',
        );
      }
      await query(em, 'RESET ROLE');
      const secondTransactionId = randomUUID();
      await insertWager(em, walletId, secondTransactionId);
      await query(
        em,
        `GRANT UPDATE, DELETE ON public.wallet_ledger_entries TO "${role}"`,
      );
      await query(em, `SET LOCAL ROLE "${role}"`);
      await insertLedger(em, walletId, secondTransactionId, randomUUID());
      for (const sql of [
        'UPDATE wallet_ledger_entries SET amount = 2 WHERE id = ?',
        'DELETE FROM wallet_ledger_entries WHERE id = ?',
      ]) {
        expect(await rejectedStatement(em, sql, [ledgerId])).toContain(
          'wallet ledger is append-only',
        );
      }
      const rows = await query(
        em,
        'SELECT id FROM wallet_ledger_entries WHERE id = ?',
        [ledgerId],
      );
      expect(rows).toHaveLength(1);
    });
  });

  it('rolls back exceptional test fixture cleanup without leaving the trigger disabled', async () => {
    await rollbackFixture(orm, async (em) => {
      const { walletId, ledgerId } = await insertFixture(em);
      await query(em, 'SAVEPOINT fixture_cleanup');
      await deleteTestLedgerEntries(em, walletId);
      expect(
        await query(em, 'SELECT id FROM wallet_ledger_entries WHERE id = ?', [
          ledgerId,
        ]),
      ).toHaveLength(0);
      await query(em, 'ROLLBACK TO SAVEPOINT fixture_cleanup');
      await query(em, 'RELEASE SAVEPOINT fixture_cleanup');
      expect(
        await query(em, 'SELECT id FROM wallet_ledger_entries WHERE id = ?', [
          ledgerId,
        ]),
      ).toHaveLength(1);
      expect(
        await rejectedStatement(
          em,
          'DELETE FROM wallet_ledger_entries WHERE id = ?',
          [ledgerId],
        ),
      ).toContain('wallet ledger is append-only');
    });
  });

  it('rejects every non-finite value in each persisted monetary column', async () => {
    await rollbackFixture(orm, async (em) => {
      const { walletId } = await insertFixture(em);
      const columns = [
        'wallet.balance',
        'wager.amount',
        'wager.result_balance_amount',
        'ledger.amount',
        'ledger.balance_before',
        'ledger.balance_after',
      ];
      for (const column of columns) {
        for (const value of ['NaN', 'Infinity', '-Infinity']) {
          let sql: string;
          let params: unknown[];
          if (column === 'wallet.balance') {
            sql = `INSERT INTO wallets (id, player_id, currency, balance, created_at, updated_at)
              VALUES (?, ?, 'BRL', ?, now(), now())`;
            params = [randomUUID(), randomUUID(), value];
          } else if (column.startsWith('wager.')) {
            const amount = column === 'wager.amount' ? value : '1.00';
            const balance =
              column === 'wager.result_balance_amount' ? value : null;
            sql = `INSERT INTO wager_transactions
              (id, provider_id, external_transaction_id, idempotency_key, payload_hash,
               wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
               result_balance_amount, result_balance_currency, created_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, 'round', 'game', 'BET', 'PENDING', ?, 'BRL', ?, ?, now())`;
            params = [
              randomUUID(),
              randomUUID(),
              randomUUID(),
              randomUUID(),
              'a'.repeat(64),
              walletId,
              randomUUID(),
              amount,
              balance,
              balance === null ? null : 'BRL',
            ];
          } else {
            const transactionId = randomUUID();
            await insertWager(em, walletId, transactionId);
            sql = `INSERT INTO wallet_ledger_entries
              (id, wallet_id, transaction_id, direction, amount, currency,
               balance_before, balance_after, created_at)
              VALUES (?, ?, ?, 'CREDIT', ?, 'BRL', ?, ?, now())`;
            params = [
              randomUUID(),
              walletId,
              transactionId,
              column === 'ledger.amount' ? value : '1.00',
              column === 'ledger.balance_before' ? value : '0.00',
              column === 'ledger.balance_after' ? value : '1.00',
            ];
          }
          const error = await rejectedStatement(em, sql, params);
          expect(error.length).toBeGreaterThan(0);
          expect(error).toContain(
            value === 'NaN' ? 'check constraint' : 'numeric field overflow',
          );
        }
      }
    });
  });

  it('installs an independently effective finite check for every monetary column', async () => {
    await rollbackFixture(orm, async (em) => {
      const constraints = [
        'chk_wallets_balance_finite',
        'chk_wager_amount_finite',
        'chk_wager_result_balance_finite',
        'chk_ledger_amount_finite',
        'chk_ledger_balance_before_finite',
        'chk_ledger_balance_after_finite',
      ];
      const columns = [
        'balance',
        'amount',
        'result_balance_amount',
        'amount',
        'balance_before',
        'balance_after',
      ];
      for (const [index, name] of constraints.entries()) {
        const rows = await query(
          em,
          `SELECT pg_get_constraintdef(oid) AS definition FROM pg_constraint
           WHERE conname = ? AND connamespace = 'public'::regnamespace`,
          [name],
        );
        expect(rows).toHaveLength(1);
        const definition = String(rows[0]?.definition);
        const column = columns[index];
        await query(
          em,
          `CREATE TEMP TABLE finite_test_${index} ("${column}" numeric(19,2), ${definition})`,
        );
        expect(
          await rejectedStatement(
            em,
            `INSERT INTO finite_test_${index} VALUES ('NaN')`,
            [],
          ),
        ).toContain('check constraint');
        await query(
          em,
          `INSERT INTO finite_test_${index} VALUES (1.00), (NULL)`,
        );
      }
    });
  });

  it('fails explicitly on historical non-finite values and supports rollback', async () => {
    for (const invalid of [
      { table: 'wallets', values: "'NaN'" },
      { table: 'wager_transactions', values: "'NaN', 1" },
      { table: 'wager_transactions', values: "1, 'NaN'" },
      { table: 'wallet_ledger_entries', values: "'NaN', 0, 1" },
      { table: 'wallet_ledger_entries', values: "1, 'NaN', 1" },
      { table: 'wallet_ledger_entries', values: "1, 0, 'NaN'" },
      undefined,
    ]) {
      await rollbackFixture(orm, async (em) => {
        const schema = `ledger_migration_${randomUUID().replace(/-/g, '')}`;
        await query(em, `CREATE SCHEMA "${schema}"`);
        await query(em, `SET LOCAL search_path TO "${schema}"`);
        await query(em, 'CREATE TABLE wallets (balance numeric(19,2))');
        await query(
          em,
          'CREATE TABLE wager_transactions (amount numeric(19,2), result_balance_amount numeric(19,2))',
        );
        await query(
          em,
          'CREATE TABLE wallet_ledger_entries (amount numeric(19,2), balance_before numeric(19,2), balance_after numeric(19,2))',
        );
        if (invalid)
          await query(
            em,
            `INSERT INTO "${invalid.table}" VALUES (${invalid.values})`,
          );
        const migration =
          new Migration20261128200000_ledger_immutability_and_finite_money(
            orm.driver,
            orm.config,
          );
        migration.up();
        const sql = migration.getQueries()[0];
        if (typeof sql !== 'string') throw new Error('Expected migration SQL');
        if (invalid) {
          expect(await rejectedStatement(em, sql, [])).toContain('non-finite');
          const remaining = await query(
            em,
            `SELECT count(*)::int AS count FROM "${schema}"."${invalid.table}"`,
          );
          expect(remaining[0]?.count).toBe(1);
        } else {
          const roleRows = await query(em, 'SELECT current_user AS role');
          expect(roleRows[0]?.role).toBe(config?.user);
          await query(
            em,
            `GRANT UPDATE, DELETE, TRUNCATE ON wallet_ledger_entries TO PUBLIC, "${config?.user?.replace(/"/g, '""')}"`,
          );
          await query(em, sql);
          const revokedGrants = await query(
            em,
            `SELECT count(*)::int AS count
            FROM pg_class c, LATERAL aclexplode(c.relacl) acl
            WHERE c.oid = 'wallet_ledger_entries'::regclass
              AND acl.grantee IN (0, (SELECT oid FROM pg_roles WHERE rolname = current_user))
              AND acl.privilege_type IN ('UPDATE', 'DELETE', 'TRUNCATE')`,
          );
          expect(revokedGrants[0]?.count).toBe(0);
          migration.reset();
          migration.down();
          const down = migration.getQueries()[0];
          if (typeof down !== 'string')
            throw new Error('Expected rollback SQL');
          await query(em, down);
          const triggers = await query(
            em,
            `SELECT count(*)::int AS count FROM pg_trigger
            WHERE tgrelid = 'wallet_ledger_entries'::regclass AND NOT tgisinternal`,
          );
          expect(triggers[0]?.count).toBe(0);
        }
      });
    }
  });
});

async function query(em: EntityManager, sql: string, params: unknown[] = []) {
  const tx = em.getTransactionContext();
  if (!tx) throw new Error('Test transaction missing');
  return (await em.getConnection().execute(sql, params, 'all', tx)) as Array<
    Record<string, unknown>
  >;
}

async function rejectedStatement(
  em: EntityManager,
  sql: string,
  params: unknown[],
) {
  await query(em, 'SAVEPOINT expected_failure');
  let error: unknown;
  try {
    await query(em, sql, params);
  } catch (caught) {
    error = caught;
  }
  await query(em, 'ROLLBACK TO SAVEPOINT expected_failure');
  await query(em, 'RELEASE SAVEPOINT expected_failure');
  if (!(error instanceof Error)) throw new Error('Expected statement to fail');
  return error.message;
}

async function rollbackFixture(
  orm: MikroORM,
  fn: (em: EntityManager) => Promise<void>,
) {
  let error: unknown;
  try {
    await orm.em.fork().transactional(async (em) => {
      await fn(em);
      throw new Error(rollbackMessage);
    });
  } catch (caught) {
    error = caught;
  }
  if (!(error instanceof Error) || error.message !== rollbackMessage)
    throw error;
}

async function insertFixture(em: EntityManager) {
  const walletId = randomUUID();
  const transactionId = randomUUID();
  const ledgerId = randomUUID();
  await query(
    em,
    `INSERT INTO wallets (id, player_id, currency, balance, created_at, updated_at)
     VALUES (?, ?, 'BRL', 1, now(), now())`,
    [walletId, randomUUID()],
  );
  await insertWager(em, walletId, transactionId);
  await insertLedger(em, walletId, transactionId, ledgerId);
  return { walletId, transactionId, ledgerId };
}

async function insertWager(
  em: EntityManager,
  walletId: string,
  transactionId: string,
) {
  await query(
    em,
    `INSERT INTO wager_transactions
     (id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, 'round', 'game', 'BET', 'PENDING', 1, 'BRL', now())`,
    [
      transactionId,
      randomUUID(),
      randomUUID(),
      randomUUID(),
      'a'.repeat(64),
      walletId,
      randomUUID(),
    ],
  );
}

async function insertLedger(
  em: EntityManager,
  walletId: string,
  transactionId: string,
  ledgerId: string,
) {
  await query(
    em,
    `INSERT INTO wallet_ledger_entries
     (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, created_at)
     VALUES (?, ?, ?, 'CREDIT', 1, 'BRL', 0, 1, now())`,
    [ledgerId, walletId, transactionId],
  );
}
