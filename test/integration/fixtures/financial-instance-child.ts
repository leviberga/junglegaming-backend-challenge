import { createInterface } from 'node:readline';
import { MikroORM } from '@mikro-orm/postgresql';

import config from '../../../mikro-orm.config';
import { ProcessWagerTransactionUseCase } from '../../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { WagerTransactionKind } from '../../../src/domain/wager-transaction/wager-transaction-kind';
import { MikroOrmTransactionManager } from '../../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmWalletRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmOutboxRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { readIntegrationDatabaseConfig } from '../helpers/integration-database';

async function main(): Promise<void> {
  const [walletId, playerId, key] = process.argv.slice(2);
  if (!walletId || !playerId || !key) throw new Error('Missing fixture input');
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
    const repository = new MikroOrmWalletRepository(em);
    const wallet = new Proxy(repository, {
      get(target, property, receiver) {
        if (property === 'findByIdForUpdate') {
          return async (id: string) => {
            const result = await target.findByIdForUpdate(id);
            if (!result) throw new Error('Expected the wallet to be locked');
            const tx = em.getTransactionContext();
            if (!tx) throw new Error('Expected an active transaction');
            const rows = (await em
              .getConnection()
              .execute(
                'SELECT pg_backend_pid() AS pid',
                [],
                'all',
                tx,
              )) as Array<{ pid: number }>;
            process.stdout.write(
              `FINANCIAL_LOCKED ${JSON.stringify({ pid: process.pid, databasePid: rows[0]!.pid })}\n`,
            );
            const input = createInterface({ input: process.stdin });
            await new Promise<void>((resolve) =>
              input.once('line', () => resolve()),
            );
            input.close();
            return result;
          };
        }
        return Reflect.get(target, property, receiver);
      },
    });
    const useCase = new ProcessWagerTransactionUseCase(
      wallet,
      new MikroOrmWalletLedgerRepository(em),
      new MikroOrmWagerTransactionRepository(em),
      new MikroOrmOutboxRepository(em),
      new MikroOrmTransactionManager(em),
    );
    const result = await useCase.execute({
      providerId: 'independent-instance',
      externalTransactionId: key,
      idempotencyKey: key,
      walletId,
      playerId,
      roundId: 'independent-round',
      gameId: 'independent-game',
      kind: WagerTransactionKind.BET,
      money: { amount: '25.00', currency: 'BRL' },
    });
    process.stdout.write(
      `FINANCIAL_COMPLETED ${JSON.stringify({ status: result.status, balance: result.balance.toJSON() })}\n`,
    );
  } finally {
    await orm.close();
  }
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.stack : String(error));
  process.exitCode = 1;
});
