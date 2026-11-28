import type { EntityManager } from '@mikro-orm/postgresql';

import { readIntegrationDatabaseConfig } from './integration-database';

export async function deleteTestLedgerEntries(
  em: EntityManager,
  walletId: string,
): Promise<void> {
  const tx = em.getTransactionContext();
  if (!tx) throw new Error('Ledger fixture cleanup requires a transaction');
  const expectedDatabase = readIntegrationDatabaseConfig().databaseName;
  const rows = (await em
    .getConnection()
    .execute('SELECT current_database() AS database', [], 'all', tx)) as Array<{
    database: string;
  }>;
  if (rows[0]?.database !== expectedDatabase) {
    throw new Error('Ledger fixture cleanup requires the integration database');
  }
  await em
    .getConnection()
    .execute(
      'ALTER TABLE public.wallet_ledger_entries DISABLE TRIGGER trg_wallet_ledger_append_only',
      [],
      'run',
      tx,
    );
  await em
    .getConnection()
    .execute(
      'DELETE FROM public.wallet_ledger_entries WHERE wallet_id = ?',
      [walletId],
      'run',
      tx,
    );
  await em
    .getConnection()
    .execute(
      'ALTER TABLE public.wallet_ledger_entries ENABLE TRIGGER trg_wallet_ledger_append_only',
      [],
      'run',
      tx,
    );
}
