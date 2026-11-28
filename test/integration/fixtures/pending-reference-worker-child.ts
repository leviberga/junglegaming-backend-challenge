import { MikroORM } from '@mikro-orm/postgresql';

import config from '../../../mikro-orm.config';
import { readIntegrationDatabaseConfig } from '../helpers/integration-database';
import { MikroOrmTransactionManager } from '../../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmPendingReferenceJobRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-pending-reference-job.repository';
import { MikroOrmWalletRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmOutboxRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { ProcessWagerTransactionUseCase } from '../../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import type { PendingReferenceClaim } from '../../../src/application/ports/repositories/pending-reference-job.repository';

async function main(): Promise<void> {
  const database = readIntegrationDatabaseConfig();
  const orm = await MikroORM.init({
    ...config,
    host: database.host,
    port: database.port,
    dbName: database.databaseName,
    user: database.user,
    password: database.password,
  });
  try {
    const em = orm.em.fork({ useContext: true });
    const manager = new MikroOrmTransactionManager(em);
    const jobs = new MikroOrmPendingReferenceJobRepository(em);
    const useCase = new ProcessWagerTransactionUseCase(
      new MikroOrmWalletRepository(em),
      new MikroOrmWalletLedgerRepository(em),
      new MikroOrmWagerTransactionRepository(em),
      new MikroOrmOutboxRepository(em),
      manager,
    );
    const selected = await manager.runInTransaction(() =>
      jobs.claimNext({
        leaseDurationMs: 30000,
        backoffMinMs: 1000,
        backoffMaxMs: 300000,
        maxErrors: 8,
      }),
    );
    if (!selected || selected.kind !== 'claimed') throw new Error('No claim');
    if (process.argv[2] === 'claim') {
      await waitForTermination('claim', selected.claim);
      return;
    }
    await manager.runInTransaction(async () => {
      if (!(await jobs.lockClaim(selected.claim)))
        throw new Error('Stale claim');
      await useCase.resumePendingReference(selected.claim.transactionId);
      if (process.argv[2] === 'before-commit') {
        await waitForTermination('before-commit', selected.claim);
      }
    });
    if (process.argv[2] !== 'after-commit') throw new Error('Invalid mode');
    await waitForTermination('after-commit', selected.claim);
  } finally {
    await orm.close();
  }
}

async function waitForTermination(
  stage: string,
  claim: PendingReferenceClaim,
): Promise<void> {
  process.stdout.write(
    `PENDING_CRASH_READY ${JSON.stringify({ stage, claim })}\n`,
  );
  process.stdin.resume();
  await new Promise<void>((resolve) => process.stdin.once('end', resolve));
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.stack : String(error));
  process.exitCode = 1;
});
