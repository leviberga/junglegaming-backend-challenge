import { MikroORM } from '@mikro-orm/postgresql';

import config from '../mikro-orm.config';
import { MikroOrmTransactionManager } from '../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmPendingReferenceJobRepository } from '../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-pending-reference-job.repository';

async function main(): Promise<void> {
  const transactionId = process.argv[2];
  if (
    !transactionId ||
    !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(transactionId)
  ) {
    throw new Error('Provide the pending transaction UUID');
  }

  const orm = await MikroORM.init(config);
  try {
    const em = orm.em.fork({ clear: true, useContext: true });
    const manager = new MikroOrmTransactionManager(em);
    const jobs = new MikroOrmPendingReferenceJobRepository(em);
    const unblocked = await manager.runInTransaction(() =>
      jobs.unblock(transactionId),
    );
    if (!unblocked) {
      throw new Error('No blocked pending-reference job exists for this ID');
    }
    console.log(`Unblocked pending-reference job for ${transactionId}`);
  } finally {
    await orm.close();
  }
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
