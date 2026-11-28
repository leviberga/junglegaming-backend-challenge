import { afterAll, beforeAll, describe, expect, it, spyOn } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { UniqueConstraintViolationException } from '@mikro-orm/core';
import { MikroORM } from '@mikro-orm/postgresql';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';

import { IdempotencyConflictError } from '../../src/application/errors/idempotency-conflict.error';
import type { TransactionManager } from '../../src/application/ports/transaction-manager';
import type { WalletLedgerRepository } from '../../src/application/ports/repositories/wallet-ledger.repository';
import type { OutboxRepository } from '../../src/application/ports/repositories/outbox.repository';
import type { WagerTransactionRepository } from '../../src/application/ports/repositories/wager-transaction.repository';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { OpenWalletUseCase } from '../../src/application/use-cases/wallet/open-wallet/open-wallet.use-case';
import { createEventContext } from '../../src/application/events/create-event-context';
import { Money } from '../../src/domain/shared/value-objects/money';
import { WagerTransactionFailureCode } from '../../src/domain/wager-transaction/wager-transaction-failure-code';
import { WagerTransactionKind } from '../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../src/domain/wager-transaction/wager-transaction-status';
import { Wallet } from '../../src/domain/wallet/wallet';
import type { WagerTransaction } from '../../src/domain/wager-transaction/wager-transaction';
import type { WalletLedgerEntry } from '../../src/domain/wallet/wallet-ledger-entry';
import type { OutboxMessage } from '../../src/domain/messaging/outbox-message';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { MikroOrmTransactionManager } from '../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmWagerTransactionRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmWalletLedgerRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWalletRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { MikroOrmInboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { MikroOrmPendingReferenceJobRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-pending-reference-job.repository';
import { PendingReferenceRecoveryWorker } from '../../src/infrastructure/persistence/mikro-orm/pending-reference-recovery.worker';
import type { PendingReferenceWorkerOptions } from '../../src/application/workers/pending-reference/pending-reference-worker.options';
import { Migration20261128170000_pending_reference_context } from '../../src/infrastructure/persistence/mikro-orm/migrations/Migration20261128170000_pending_reference_context';
import { Migration20261128180000_pending_reference_jobs } from '../../src/infrastructure/persistence/mikro-orm/migrations/Migration20261128180000_pending_reference_jobs';
import { Migration20261128190000_wager_idempotency_keys } from '../../src/infrastructure/persistence/mikro-orm/migrations/Migration20261128190000_wager_idempotency_keys';
import { readOptionalIntegrationDatabaseConfig } from './helpers/integration-database';
import { crashPendingReferenceProcess } from './helpers/pending-reference-crash-process';
import { deleteTestLedgerEntries } from './helpers/ledger-cleanup';
import { AcceptanceChildProcess } from './helpers/acceptance-child-process';

const databaseConfig = readOptionalIntegrationDatabaseConfig();
const recoveryOptions: PendingReferenceWorkerOptions = {
  enabled: true,
  pollIntervalMs: 1000,
  batchSize: 10,
  backoffMinMs: 1000,
  backoffMaxMs: 300000,
  transactionTimeoutMs: 10000,
  shutdownTimeoutMs: 30000,
  leaseDurationMs: 30000,
  maxErrors: 8,
};
const recoveryPolicy = {
  leaseDurationMs: recoveryOptions.leaseDurationMs,
  backoffMinMs: recoveryOptions.backoffMinMs,
  backoffMaxMs: recoveryOptions.backoffMaxMs,
  maxErrors: recoveryOptions.maxErrors,
};

describe.skipIf(!databaseConfig)(
  'ProcessWagerTransactionUseCase PostgreSQL integration',
  () => {
    let orm: MikroORM;

    beforeAll(async () => {
      if (!databaseConfig) {
        throw new Error('Integration database configuration is required');
      }

      orm = await MikroORM.init({
        driver: PostgreSqlDriver,
        host: databaseConfig.host,
        port: databaseConfig.port,
        dbName: databaseConfig.databaseName,
        user: databaseConfig.user,
        password: databaseConfig.password,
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
      if (orm) {
        await orm.close();
      }
    });

    it('backfills original keys including OPENING and rejects duplicate historical keys', async () => {
      for (const duplicate of [false, true]) {
        const em = orm.em.fork({ clear: true });
        const schema = `wager_keys_${randomUUID().replace(/-/g, '')}`;
        const firstId = randomUUID();
        const secondId = randomUUID();
        const error = await captureRejection(
          em.transactional(async (transactionalEm) => {
            const tx = transactionalEm.getTransactionContext();
            if (!tx) throw new Error('Migration transaction missing');
            const execute = (sql: string, params: unknown[] = []) =>
              transactionalEm.getConnection().execute(sql, params, 'all', tx);
            await execute(`CREATE SCHEMA "${schema}"`);
            await execute(`SET LOCAL search_path TO "${schema}"`);
            await execute(`CREATE TABLE wager_transactions (
              id uuid PRIMARY KEY, provider_id varchar(255) NOT NULL,
              idempotency_key varchar(255) NOT NULL, kind text NOT NULL
            )`);
            await execute(
              `INSERT INTO wager_transactions VALUES
               (?, 'internal', 'opening-key', 'OPENING'),
               (?, ?, 'opening-key', 'BET')`,
              [firstId, secondId, duplicate ? 'internal' : 'provider'],
            );
            const migration =
              new Migration20261128190000_wager_idempotency_keys(
                orm.driver,
                orm.config,
              );
            migration.up();
            for (const query of migration.getQueries()) {
              if (typeof query !== 'string') throw new Error('Expected SQL');
              await execute(query);
            }
            const rows = await execute(
              'SELECT provider_id, idempotency_key, transaction_id FROM wager_idempotency_keys ORDER BY provider_id',
            );
            expect(rows).toEqual([
              {
                provider_id: 'internal',
                idempotency_key: 'opening-key',
                transaction_id: firstId,
              },
              {
                provider_id: 'provider',
                idempotency_key: 'opening-key',
                transaction_id: secondId,
              },
            ]);
            throw new Error('rollback isolated migration test');
          }),
        );
        expect(error.message).toContain(
          duplicate
            ? 'Cannot backfill duplicate wager idempotency keys'
            : 'rollback isolated migration test',
        );
      }
    });

    it('refuses to roll back the migration while accepted aliases exist', async () => {
      const em = orm.em.fork({ clear: true });
      const schema = `wager_keys_down_${randomUUID().replace(/-/g, '')}`;
      const error = await captureRejection(
        em.transactional(async (transactionalEm) => {
          const tx = transactionalEm.getTransactionContext();
          if (!tx) throw new Error('Migration transaction missing');
          const execute = (sql: string, params: unknown[] = []) =>
            transactionalEm.getConnection().execute(sql, params, 'all', tx);
          await execute(`CREATE SCHEMA "${schema}"`);
          await execute(`SET LOCAL search_path TO "${schema}"`);
          await execute(`CREATE TABLE wager_transactions (
          id uuid PRIMARY KEY, provider_id varchar(255) NOT NULL, idempotency_key varchar(255) NOT NULL
        )`);
          const id = randomUUID();
          await execute(
            "INSERT INTO wager_transactions VALUES (?, 'p', 'original')",
            [id],
          );
          const up = new Migration20261128190000_wager_idempotency_keys(
            orm.driver,
            orm.config,
          );
          up.up();
          for (const query of up.getQueries()) {
            if (typeof query !== 'string') throw new Error('Expected SQL');
            await execute(query);
          }
          await execute(
            "INSERT INTO wager_idempotency_keys VALUES ('p', 'alias', ?)",
            [id],
          );
          const downError = await captureRejection(
            transactionalEm.transactional(async (nestedEm) => {
              const nestedTx = nestedEm.getTransactionContext();
              if (!nestedTx) throw new Error('Migration savepoint missing');
              const down = new Migration20261128190000_wager_idempotency_keys(
                orm.driver,
                orm.config,
              );
              down.down();
              for (const query of down.getQueries()) {
                if (typeof query !== 'string') throw new Error('Expected SQL');
                await nestedEm
                  .getConnection()
                  .execute(query, [], 'all', nestedTx);
              }
            }),
          );
          expect(downError.message).toContain(
            'Cannot remove idempotency aliases',
          );
          expect(
            await execute(
              "SELECT idempotency_key FROM wager_idempotency_keys WHERE idempotency_key = 'alias'",
            ),
          ).toEqual([{ idempotency_key: 'alias' }]);
          await execute(
            "DELETE FROM wager_idempotency_keys WHERE idempotency_key = 'alias'",
          );
          const down = new Migration20261128190000_wager_idempotency_keys(
            orm.driver,
            orm.config,
          );
          down.down();
          for (const query of down.getQueries()) {
            if (typeof query !== 'string') throw new Error('Expected SQL');
            await execute(query);
          }
          expect(
            await execute(
              "SELECT to_regclass('wager_idempotency_keys') AS table_name",
            ),
          ).toEqual([{ table_name: null }]);
          throw new Error('rollback isolated migration test');
        }),
      );
      expect(error.message).toBe('rollback isolated migration test');
    });

    it('reserves replay aliases per provider and enforces provider-matched references', async () => {
      const context = await createContext(orm);
      try {
        const input = makeInput(context.walletId, context.playerId, {
          providerId: 'alias-provider-x',
          externalTransactionId: 'alias-A',
          idempotencyKey: 'alias-A',
        });
        const first = await context.useCase.execute(input);
        const replay = await context.useCase.execute({
          ...input,
          idempotencyKey: 'alias-B',
        });
        expect(replay.transactionId).toBe(first.transactionId);
        expect(replay.idempotentReplay).toBe(true);
        const error = await captureRejection(
          context.useCase.execute({
            ...input,
            externalTransactionId: 'alias-B',
            idempotencyKey: 'alias-B',
          }),
        );
        expect(error).toBeInstanceOf(IdempotencyConflictError);
        const other = await context.useCase.execute({
          ...input,
          providerId: 'alias-provider-y',
          externalTransactionId: 'alias-B',
          idempotencyKey: 'alias-B',
        });
        expect(other.idempotentReplay).toBe(false);
        const counts = await context.readWalletAndCounts();
        expect(counts.transactionCount).toBe(2);
        expect(counts.ledgerCount).toBe(2);
        expect(counts.outboxCount).toBe(4);
        const rows = (await context.em
          .getConnection()
          .execute(
            'SELECT provider_id, idempotency_key, transaction_id FROM wager_idempotency_keys WHERE transaction_id IN (?, ?) ORDER BY provider_id, idempotency_key',
            [first.transactionId, other.transactionId],
          )) as Array<{
          provider_id: string;
          idempotency_key: string;
          transaction_id: string;
        }>;
        expect(rows).toEqual([
          {
            provider_id: 'alias-provider-x',
            idempotency_key: 'alias-A',
            transaction_id: first.transactionId,
          },
          {
            provider_id: 'alias-provider-x',
            idempotency_key: 'alias-B',
            transaction_id: first.transactionId,
          },
          {
            provider_id: 'alias-provider-y',
            idempotency_key: 'alias-B',
            transaction_id: other.transactionId,
          },
        ]);
        const fkError = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            await context.transactionRepository.reserveIdempotencyKey(
              'wrong-provider',
              randomUUID(),
              first.transactionId,
            );
          }),
        );
        expect(fkError.message).toContain('fk_wager_idempotency_transaction');
      } finally {
        await context.cleanup();
      }
    });

    for (const scenario of [
      { status: WagerTransactionStatus.PROCESSED, input: {} },
      {
        status: WagerTransactionStatus.REJECTED,
        input: { money: { amount: '150.00', currency: 'BRL' } },
      },
      {
        status: WagerTransactionStatus.PENDING_REFERENCE,
        input: {
          kind: WagerTransactionKind.REFUND,
          referenceExternalTransactionId: 'missing',
        },
      },
    ]) {
      it(`persists an alias for ${scenario.status} without duplicating effects`, async () => {
        const context = await createContext(orm);
        try {
          const input = makeInput(
            context.walletId,
            context.playerId,
            scenario.input,
          );
          const original = await context.useCase.execute(input);
          const before = await context.readWalletAndCounts();
          const alias = `alias-${randomUUID()}`;
          const replay = await context.useCase.execute({
            ...input,
            idempotencyKey: alias,
          });
          expect(original.status).toBe(scenario.status);
          expect(replay.status).toBe(scenario.status);
          expect(replay.transactionId).toBe(original.transactionId);
          const keys = await context.em
            .getConnection()
            .execute(
              'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
              [input.providerId, alias],
            );
          expect(keys).toEqual([{ transaction_id: original.transactionId }]);
          const after = await context.readWalletAndCounts();
          expect(after.transactionCount).toBe(before.transactionCount);
          expect(after.ledgerCount).toBe(before.ledgerCount);
          expect(after.outboxCount).toBe(before.outboxCount);
        } finally {
          await context.cleanup();
        }
      });
    }

    it('does not attach another transaction original key to a replay', async () => {
      const context = await createContext(orm);
      try {
        const first = makeInput(context.walletId, context.playerId, {
          externalTransactionId: `first-${randomUUID()}`,
          idempotencyKey: `first-${randomUUID()}`,
        });
        const second = makeInput(context.walletId, context.playerId, {
          externalTransactionId: `second-${randomUUID()}`,
          idempotencyKey: `second-${randomUUID()}`,
        });
        const original = await context.useCase.execute(first);
        const other = await context.useCase.execute(second);
        const error = await captureRejection(
          context.useCase.execute({
            ...first,
            idempotencyKey: second.idempotencyKey,
          }),
        );
        expect(error).toBeInstanceOf(IdempotencyConflictError);
        const keys = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
            [second.providerId, second.idempotencyKey],
          );
        expect(keys).toEqual([{ transaction_id: other.transactionId }]);
        expect(original.transactionId).not.toBe(other.transactionId);
        expect((await context.readWalletAndCounts()).ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back a replay alias when its enclosing transaction fails', async () => {
      const context = await createContext(orm);
      try {
        const input = makeInput(context.walletId, context.playerId, {
          idempotencyKey: 'original-rollback',
          externalTransactionId: 'original-rollback',
        });
        const first = await context.useCase.execute(input);
        const error = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            const replay = await context.useCase.execute({
              ...input,
              idempotencyKey: 'rolled-back-alias',
            });
            expect(replay.transactionId).toBe(first.transactionId);
            throw new Error('injected outer rollback');
          }),
        );
        expect(error.message).toBe('injected outer rollback');
        const rows = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
            [input.providerId, 'rolled-back-alias'],
          );
        expect(rows).toEqual([]);
        const newTransaction = await context.useCase.execute({
          ...input,
          externalTransactionId: 'new-after-rollback',
          idempotencyKey: 'rolled-back-alias',
        });
        expect(newTransaction.idempotentReplay).toBe(false);
      } finally {
        await context.cleanup();
      }
    });

    it('reserves an alias on the unique-conflict recovery path', async () => {
      const context = await createContext(orm);
      try {
        const input = makeInput(context.walletId, context.playerId, {
          externalTransactionId: `recovery-${randomUUID()}`,
          idempotencyKey: `original-${randomUUID()}`,
        });
        const original = await context.useCase.execute(input);
        const alias = `alias-${randomUUID()}`;
        let keyLookups = 0;
        let externalLookups = 0;
        let uniqueFailures = 0;
        const repository = new Proxy(context.transactionRepository, {
          get(target, property, receiver) {
            if (property === 'findByProviderIdAndIdempotencyKey') {
              return async (providerId: string, key: string) => {
                if (++keyLookups <= 2) return null;
                return target.findByProviderIdAndIdempotencyKey(
                  providerId,
                  key,
                );
              };
            }
            if (property === 'findByProviderIdAndExternalTransactionId') {
              return async (providerId: string, externalId: string) => {
                if (++externalLookups <= 2) return null;
                return target.findByProviderIdAndExternalTransactionId(
                  providerId,
                  externalId,
                );
              };
            }
            return Reflect.get(target, property, receiver);
          },
        });
        const manager: TransactionManager = {
          runInTransaction: (operation) =>
            context.transactionManager.runInTransaction(operation),
          runInTransactionOrJoin: (operation) =>
            context.transactionManager.runInTransactionOrJoin(operation),
          async flush() {
            try {
              await context.transactionManager.flush();
            } catch (error) {
              if (error instanceof UniqueConstraintViolationException)
                uniqueFailures++;
              throw error;
            }
          },
        };
        const useCase = new ProcessWagerTransactionUseCase(
          context.walletRepository,
          context.ledgerRepository,
          repository,
          context.outboxRepository,
          manager,
        );
        const replay = await useCase.execute({
          ...input,
          idempotencyKey: alias,
        });
        expect(uniqueFailures).toBe(1);
        expect(replay.transactionId).toBe(original.transactionId);
        expect(replay.idempotentReplay).toBe(true);
        const keys = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
            [input.providerId, alias],
          );
        expect(keys).toEqual([{ transaction_id: original.transactionId }]);
        const counts = await context.readWalletAndCounts();
        expect(counts.transactionCount).toBe(1);
        expect(counts.ledgerCount).toBe(1);
        expect(counts.outboxCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    for (const source of ['ledger', 'outbox'] as const) {
      it(`does not convert an unrelated ${source} uniqueness failure into a replay`, async () => {
        const context = await createContext(orm);
        try {
          let lookups = 0;
          const repository = new Proxy(context.transactionRepository, {
            get(target, property, receiver) {
              if (property === 'findByProviderIdAndIdempotencyKey') {
                return async (providerId: string, key: string) => {
                  lookups++;
                  return target.findByProviderIdAndIdempotencyKey(
                    providerId,
                    key,
                  );
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const error = new UniqueConstraintViolationException(
            Object.assign(new Error('injected unrelated uniqueness failure'), {
              constraint:
                source === 'ledger'
                  ? 'uq_ledger_wallet_transaction'
                  : 'uq_outbox_event_id',
            }),
          );
          const ledger: WalletLedgerRepository = {
            findByWalletId: (id) => context.ledgerRepository.findByWalletId(id),
            save: (entry) =>
              source === 'ledger'
                ? Promise.reject(error)
                : context.ledgerRepository.save(entry),
          };
          const outbox = new Proxy(context.outboxRepository, {
            get(target, property, receiver) {
              if (property === 'save' && source === 'outbox') {
                return () => Promise.reject(error);
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const useCase = new ProcessWagerTransactionUseCase(
            context.walletRepository,
            ledger,
            repository,
            outbox,
            context.transactionManager,
          );
          const rejected = await captureRejection(
            useCase.execute(makeInput(context.walletId, context.playerId)),
          );
          expect(rejected).toBe(error);
          expect(lookups).toBe(2);
          const counts = await context.readWalletAndCounts();
          expect(counts.transactionCount).toBe(0);
          expect(counts.ledgerCount).toBe(0);
          expect(counts.outboxCount).toBe(0);
        } finally {
          await context.cleanup();
        }
      });
    }

    it('serializes concurrent replays of the same transaction with one alias', async () => {
      const context = await createContext(orm);
      const competing = createUseCaseContext(orm);
      try {
        const input = makeInput(context.walletId, context.playerId, {
          externalTransactionId: `same-replay-${randomUUID()}`,
          idempotencyKey: `original-${randomUUID()}`,
        });
        const original = await context.useCase.execute(input);
        const alias = `shared-${randomUUID()}`;
        const barrier = new TwoPartyBarrier();
        const synchronizedReplay = (
          instance: ReturnType<typeof createUseCaseContext>,
        ) => {
          let first = true;
          const repository = new Proxy(instance.transactionRepository, {
            get(target, property, receiver) {
              if (property === 'findByProviderIdAndExternalTransactionId') {
                return async (providerId: string, externalId: string) => {
                  const result =
                    await target.findByProviderIdAndExternalTransactionId(
                      providerId,
                      externalId,
                    );
                  if (first) {
                    first = false;
                    await barrier.arrive();
                  }
                  return result;
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          return new ProcessWagerTransactionUseCase(
            instance.walletRepository,
            instance.ledgerRepository,
            repository,
            instance.outboxRepository,
            instance.transactionManager,
          );
        };
        const [first, second] = await Promise.all([
          synchronizedReplay(context).execute({
            ...input,
            idempotencyKey: alias,
          }),
          synchronizedReplay(competing).execute({
            ...input,
            idempotencyKey: alias,
          }),
        ]);
        expect(barrier.arrivalCount).toBe(2);
        expect(first.transactionId).toBe(original.transactionId);
        expect(second.transactionId).toBe(original.transactionId);
        expect(first.idempotentReplay && second.idempotentReplay).toBe(true);
        const keys = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
            [input.providerId, alias],
          );
        expect(keys).toEqual([{ transaction_id: original.transactionId }]);
        const counts = await context.readWalletAndCounts();
        expect(counts.ledgerCount).toBe(1);
        expect(counts.outboxCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    for (const outcome of ['commit', 'rollback'] as const) {
      it(`arbitrates an alias against a concurrent original key after ${outcome}`, async () => {
        const first = await createContext(orm);
        const second = await createContext(orm);
        const holder = createUseCaseContext(orm);
        let release!: () => void;
        let ready!: (pid: number) => void;
        let started!: (pid: number) => void;
        const releaseHold = new Promise<void>((resolve) => (release = resolve));
        const holdingReady = new Promise<number>(
          (resolve) => (ready = resolve),
        );
        const contenderPid = new Promise<number>(
          (resolve) => (started = resolve),
        );
        let holding: Promise<void> | undefined;
        let competing: Promise<unknown> | undefined;
        try {
          const providerId = `provider-${randomUUID()}`;
          const input = makeInput(first.walletId, first.playerId, {
            providerId,
            externalTransactionId: 'first',
            idempotencyKey: 'first',
          });
          const original = await first.useCase.execute(input);
          holding = holder.transactionManager
            .runInTransaction(async () => {
              const replay = await holder.useCase.execute({
                ...input,
                idempotencyKey: 'shared',
              });
              expect(replay.transactionId).toBe(original.transactionId);
              expect(replay.idempotentReplay).toBe(true);
              const tx = holder.em.getTransactionContext();
              if (!tx) throw new Error('Holder transaction missing');
              const rows = (await holder.em
                .getConnection()
                .execute(
                  'SELECT pg_backend_pid() AS pid',
                  [],
                  'all',
                  tx,
                )) as Array<{ pid: number }>;
              ready(rows[0].pid);
              await releaseHold;
              if (outcome === 'rollback')
                throw new Error('intentional rollback');
            })
            .catch((error: unknown) => {
              if (
                !(error instanceof Error) ||
                error.message !== 'intentional rollback'
              )
                throw error;
            });
          const holderPid = await holdingReady;
          const repositories = new Proxy(second.transactionRepository, {
            get(target, property, receiver) {
              if (property === 'save') {
                return async (transaction: WagerTransaction) => {
                  const tx = second.em.getTransactionContext();
                  if (!tx) throw new Error('Contender transaction missing');
                  const rows = (await second.em
                    .getConnection()
                    .execute(
                      'SELECT pg_backend_pid() AS pid',
                      [],
                      'all',
                      tx,
                    )) as Array<{ pid: number }>;
                  started(rows[0].pid);
                  return target.save(transaction);
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const useCase = new ProcessWagerTransactionUseCase(
            second.walletRepository,
            second.ledgerRepository,
            repositories,
            second.outboxRepository,
            second.transactionManager,
          );
          competing = useCase
            .execute(
              makeInput(second.walletId, second.playerId, {
                providerId,
                externalTransactionId: 'second',
                idempotencyKey: 'shared',
              }),
            )
            .then(
              (result) => ({ result }),
              (error: unknown) => ({ error }),
            );
          const pid = await contenderPid;
          const deadline = Date.now() + 5000;
          let waiting = false;
          while (Date.now() < deadline) {
            const rows = (await orm.em
              .fork()
              .getConnection()
              .execute('SELECT ? = ANY(pg_blocking_pids(?)) AS blocked', [
                holderPid,
                pid,
              ])) as Array<{ blocked: boolean }>;
            if (rows[0].blocked) {
              waiting = true;
              break;
            }
          }
          expect(waiting).toBe(true);
          release();
          await holding;
          const settled = (await competing) as {
            result?: { idempotentReplay: boolean };
            error?: unknown;
          };
          if (outcome === 'commit') {
            expect(settled.error).toBeInstanceOf(IdempotencyConflictError);
            expect((await second.readWalletAndCounts()).ledgerCount).toBe(0);
          } else {
            expect(settled.result?.idempotentReplay).toBe(false);
            expect((await second.readWalletAndCounts()).ledgerCount).toBe(1);
          }
        } finally {
          release();
          if (holding) await holding;
          if (competing) await competing;
          await first.cleanup();
          await second.cleanup();
        }
      }, 15000);
    }

    it('retries missing references and blocks missing context without rejecting financially', async () => {
      const context = await createContext(orm);
      const worker = new PendingReferenceRecoveryWorker(
        context.em,
        recoveryOptions,
      );
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'not-yet-present',
          }),
          createEventContext({ correlationId: 'recoverable-original' }),
        );
        await worker.runBatch();
        const rows = (await context.em.getConnection().execute(
          `SELECT status, missing_attempts, error_attempts,
                  next_attempt_at > clock_timestamp() AS delayed
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          status: string;
          missing_attempts: number;
          error_attempts: number;
          delayed: boolean;
        }>;
        expect(rows[0]).toEqual({
          status: 'READY',
          missing_attempts: 1,
          error_attempts: 0,
          delayed: true,
        });
        await context.em
          .getConnection()
          .execute(
            'DELETE FROM wager_pending_reference_contexts WHERE transaction_id = ?',
            [pending.transactionId],
          );
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs SET next_attempt_at = clock_timestamp()
           WHERE transaction_id = ?`,
          [pending.transactionId],
        );
        await worker.runBatch();
        const blocked = (await context.em.getConnection().execute(
          `SELECT j.status, t.status AS financial_status, j.error_attempts
           FROM wager_pending_reference_jobs j
           JOIN wager_transactions t ON t.id = j.transaction_id
           WHERE j.transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          status: string;
          financial_status: string;
          error_attempts: number;
        }>;
        expect(blocked[0]).toEqual({
          status: 'BLOCKED',
          financial_status: 'PENDING_REFERENCE',
          error_attempts: 1,
        });
        expect(
          await captureRejection(worker.unblock(pending.transactionId)),
        ).toBeInstanceOf(Error);
        await context.em.getConnection().execute(
          `INSERT INTO wager_pending_reference_contexts (transaction_id, correlation_id)
           VALUES (?, ?)`,
          [pending.transactionId, 'recoverable-original'],
        );
        expect(await worker.unblock(pending.transactionId)).toBe(true);
        const unblocked = (await context.em.getConnection().execute(
          `SELECT status, error_attempts, missing_attempts,
                  expires_at > clock_timestamp() + interval '23 hours' AS renewed
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          status: string;
          error_attempts: number;
          missing_attempts: number;
          renewed: boolean;
        }>;
        expect(unblocked[0]).toEqual({
          status: 'READY',
          error_attempts: 0,
          missing_attempts: 1,
          renewed: true,
        });
      } finally {
        await context.cleanup();
      }
    });

    it('caps the missing-reference exponential backoff at five minutes', async () => {
      const context = await createContext(orm);
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'backoff-bet',
          }),
        );
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs SET missing_attempts = 30
           WHERE transaction_id = ?`,
          [pending.transactionId],
        );
        await new PendingReferenceRecoveryWorker(
          context.em,
          recoveryOptions,
        ).runBatch();
        const rows = (await context.em.getConnection().execute(
          `SELECT missing_attempts,
             extract(epoch FROM (next_attempt_at - last_attempt_at)) * 1000 AS delay_ms
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{ missing_attempts: number; delay_ms: string }>;
        expect(rows[0].missing_attempts).toBe(31);
        expect(Number(rows[0].delay_ms)).toBeGreaterThanOrEqual(300000);
        expect(Number(rows[0].delay_ms)).toBeLessThan(301000);
      } finally {
        await context.cleanup();
      }
    });

    it('fences expired claims and records the interrupted attempt only once', async () => {
      const context = await createContext(orm);
      const jobs = new MikroOrmPendingReferenceJobRepository(context.em);
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'future-bet',
          }),
        );
        const first = await context.transactionManager.runInTransaction(() =>
          jobs.claimNext(recoveryPolicy),
        );
        if (!first || first.kind !== 'claimed')
          throw new Error('Expected claim');
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs SET lease_until = clock_timestamp() - interval '1 second'
           WHERE transaction_id = ?`,
          [pending.transactionId],
        );
        const recovered = await context.transactionManager.runInTransaction(
          () => jobs.claimNext(recoveryPolicy),
        );
        expect(recovered?.kind).toBe('recovered');
        const stale = await context.transactionManager.runInTransaction(() =>
          jobs.recordFailure(first.claim, 'old failure', false, recoveryPolicy),
        );
        expect(stale).toBe(false);
        const rows = (await context.em.getConnection().execute(
          `SELECT status, error_attempts, revision
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          status: string;
          error_attempts: number;
          revision: number;
        }>;
        expect(rows[0].status).toBe('READY');
        expect(rows[0].error_attempts).toBe(1);
        expect(rows[0].revision).toBeGreaterThan(first.claim.revision);
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs SET next_attempt_at = clock_timestamp()
           WHERE transaction_id = ?`,
          [pending.transactionId],
        );
        await new PendingReferenceRecoveryWorker(
          context.em,
          recoveryOptions,
        ).runBatch();
        const successfulRetry = (await context.em.getConnection().execute(
          `SELECT missing_attempts, error_attempts, last_error
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          missing_attempts: number;
          error_attempts: number;
          last_error: string | null;
        }>;
        expect(successfulRetry[0]).toEqual({
          missing_attempts: 1,
          error_attempts: 0,
          last_error: null,
        });
      } finally {
        await context.cleanup();
      }
    });

    it('skips a locked wallet while claiming an eligible job on another wallet', async () => {
      const locked = await createContext(orm);
      const available = await createContext(orm);
      const holder = createUseCaseContext(orm);
      let release!: () => void;
      let acquired!: () => void;
      const releaseLock = new Promise<void>((resolve) => (release = resolve));
      const lockAcquired = new Promise<void>((resolve) => (acquired = resolve));
      let holding: Promise<void> | undefined;
      try {
        const first = await locked.useCase.execute(
          makeInput(locked.walletId, locked.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'locked-bet',
          }),
        );
        const second = await available.useCase.execute(
          makeInput(available.walletId, available.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'available-bet',
          }),
        );
        await locked.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs SET next_attempt_at =
             clock_timestamp() - CASE WHEN transaction_id = ? THEN interval '2 seconds'
                                      ELSE interval '1 second' END
           WHERE transaction_id IN (?, ?)`,
          [first.transactionId, first.transactionId, second.transactionId],
        );
        holding = holder.transactionManager.runInTransaction(async () => {
          await holder.walletRepository.findByIdForUpdate(locked.walletId);
          acquired();
          await releaseLock;
        });
        await lockAcquired;
        const jobs = new MikroOrmPendingReferenceJobRepository(available.em);
        const claim = await available.transactionManager.runInTransaction(() =>
          jobs.claimNext(recoveryPolicy),
        );
        if (!claim || claim.kind !== 'claimed')
          throw new Error('Expected claim');
        expect(claim.claim.transactionId).toBe(second.transactionId);
      } finally {
        release();
        if (holding) await holding;
        await locked.cleanup();
        await available.cleanup();
      }
    });

    for (const blockedRow of ['transaction', 'job'] as const) {
      it(`locks wallet before transaction before job when ${blockedRow} is blocked`, async () => {
        const context = await createContext(orm);
        const holder = createUseCaseContext(orm);
        const claimant = createUseCaseContext(orm);
        const probe = createUseCaseContext(orm);
        let release!: () => void;
        let acquired!: () => void;
        let claimantStarted!: (pid: number) => void;
        const releaseLock = new Promise<void>((resolve) => (release = resolve));
        const locked = new Promise<void>((resolve) => (acquired = resolve));
        const claimantPid = new Promise<number>(
          (resolve) => (claimantStarted = resolve),
        );
        let holding: Promise<void> | undefined;
        let claiming: Promise<unknown> | undefined;
        try {
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.REFUND,
              referenceExternalTransactionId: `lock-order-${blockedRow}`,
            }),
          );
          holding = holder.transactionManager.runInTransaction(async () => {
            const transaction = holder.em.getTransactionContext();
            if (!transaction) throw new Error('Missing blocker transaction');
            await holder.em
              .getConnection()
              .execute(
                blockedRow === 'transaction'
                  ? 'SELECT id FROM wager_transactions WHERE id = ? FOR UPDATE'
                  : 'SELECT transaction_id FROM wager_pending_reference_jobs WHERE transaction_id = ? FOR UPDATE',
                [pending.transactionId],
                'all',
                transaction,
              );
            acquired();
            await releaseLock;
          });
          await locked;
          claiming = claimant.transactionManager.runInTransaction(async () => {
            const transaction = claimant.em.getTransactionContext();
            if (!transaction) throw new Error('Missing claimant transaction');
            const rows = (await claimant.em
              .getConnection()
              .execute(
                'SELECT pg_backend_pid() AS pid',
                [],
                'all',
                transaction,
              )) as Array<{ pid: number }>;
            claimantStarted(rows[0].pid);
            return new MikroOrmPendingReferenceJobRepository(
              claimant.em,
            ).claimNext(recoveryPolicy);
          });
          const pid = await claimantPid;
          const deadline = Date.now() + 5000;
          let waiting = false;
          while (Date.now() < deadline) {
            const rows = (await probe.em
              .getConnection()
              .execute('SELECT cardinality(pg_blocking_pids(?)) AS count', [
                pid,
              ])) as Array<{ count: number }>;
            if (rows[0].count > 0) {
              waiting = true;
              break;
            }
            await new Promise((resolve) => setTimeout(resolve, 10));
          }
          expect(waiting).toBe(true);
          const error = await captureRejection(
            probe.transactionManager.runInTransaction(async () => {
              const transaction = probe.em.getTransactionContext();
              if (!transaction) throw new Error('Missing probe transaction');
              await probe.em
                .getConnection()
                .execute(
                  blockedRow === 'transaction'
                    ? 'SELECT id FROM wallets WHERE id = ? FOR UPDATE NOWAIT'
                    : 'SELECT id FROM wager_transactions WHERE id = ? FOR UPDATE NOWAIT',
                  [
                    blockedRow === 'transaction'
                      ? context.walletId
                      : pending.transactionId,
                  ],
                  'all',
                  transaction,
                );
            }),
          );
          expect(error.message).toContain('could not obtain lock');
        } finally {
          release();
          if (holding) await holding;
          if (claiming) await claiming;
          await context.cleanup();
        }
      }, 15000);
    }

    it('blocks after eight consecutive technical failures and excludes the job', async () => {
      const context = await createContext(orm);
      const jobs = new MikroOrmPendingReferenceJobRepository(context.em);
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'future-error-bet',
          }),
        );
        for (let attempt = 1; attempt <= 8; attempt++) {
          const selected = await context.transactionManager.runInTransaction(
            () => jobs.claimNext(recoveryPolicy),
          );
          if (!selected || selected.kind !== 'claimed')
            throw new Error('Expected claim');
          expect(
            await context.transactionManager.runInTransaction(() =>
              jobs.recordFailure(
                selected.claim,
                'injected',
                false,
                recoveryPolicy,
              ),
            ),
          ).toBe(true);
          if (attempt < 8) {
            await context.em.getConnection().execute(
              `UPDATE wager_pending_reference_jobs SET next_attempt_at = clock_timestamp()
               WHERE transaction_id = ?`,
              [pending.transactionId],
            );
          }
        }
        const state = (await context.em.getConnection().execute(
          `SELECT status, error_attempts, missing_attempts
           FROM wager_pending_reference_jobs WHERE transaction_id = ?`,
          [pending.transactionId],
        )) as Array<{
          status: string;
          error_attempts: number;
          missing_attempts: number;
        }>;
        expect(state[0]).toEqual({
          status: 'BLOCKED',
          error_attempts: 8,
          missing_attempts: 0,
        });
        expect(
          await context.transactionManager.runInTransaction(() =>
            jobs.claimNext(recoveryPolicy),
          ),
        ).toBeNull();
      } finally {
        await context.cleanup();
      }
    });

    for (const kind of [
      WagerTransactionKind.REFUND,
      WagerTransactionKind.ROLLBACK,
      WagerTransactionKind.WIN,
    ]) {
      it(`resolves ${kind} only within its provider when external IDs overlap`, async () => {
        const context = await createContext(orm);
        const worker = new PendingReferenceRecoveryWorker(
          context.em,
          recoveryOptions,
        );
        try {
          const providerA = `provider-a-${randomUUID()}`;
          const providerB = `provider-b-${randomUUID()}`;
          const reference = `reference-${randomUUID()}`;
          const otherBet = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              providerId: providerB,
              externalTransactionId: reference,
            }),
          );
          const input = makeInput(context.walletId, context.playerId, {
            providerId: providerA,
            kind,
            referenceExternalTransactionId: reference,
            money: {
              amount: kind === WagerTransactionKind.WIN ? '5.00' : '10.00',
              currency: 'BRL',
            },
          });
          const pending = await context.useCase.execute(input);
          expect(pending.status).toBe(WagerTransactionStatus.PENDING_REFERENCE);
          expect((await context.readWalletAndCounts()).ledgerCount).toBe(1);
          const alias = `alias-${randomUUID()}`;
          expect(
            (await context.useCase.execute({ ...input, idempotencyKey: alias }))
              .idempotentReplay,
          ).toBe(true);
          const correctBet = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              providerId: providerA,
              externalTransactionId: reference,
            }),
          );
          await worker.runBatch();
          const rows = (await context.em.getConnection().execute(
            `SELECT t.status, t.reference_transaction_id, t.result_balance_amount::text AS snapshot,
              (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
              (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger,
              (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text) AS events
             FROM wager_transactions t WHERE t.id = ?`,
            [pending.transactionId],
          )) as Array<{
            status: string;
            reference_transaction_id: string;
            snapshot: string;
            jobs: number;
            ledger: number;
            events: number;
          }>;
          expect(rows).toEqual([
            {
              status: 'PROCESSED',
              reference_transaction_id: correctBet.transactionId,
              snapshot: kind === WagerTransactionKind.WIN ? '85.00' : '90.00',
              jobs: 0,
              ledger: 1,
              events: 2,
            },
          ]);
          expect(correctBet.transactionId).not.toBe(otherBet.transactionId);
          expect(
            (await context.useCase.execute({ ...input, idempotencyKey: alias }))
              .status,
          ).toBe(WagerTransactionStatus.PROCESSED);
          expect(
            await captureRejection(
              context.useCase.execute({
                ...input,
                externalTransactionId: `other-${randomUUID()}`,
                idempotencyKey: alias,
              }),
            ),
          ).toBeInstanceOf(IdempotencyConflictError);
          expect((await context.readWalletAndCounts()).ledgerCount).toBe(3);
        } finally {
          await context.cleanup();
        }
      });
    }

    for (const mismatch of ['wallet', 'player', 'currency', 'round'] as const) {
      it(`rejects a later same-provider reference with incompatible ${mismatch}`, async () => {
        const context = await createContext(orm);
        const other =
          mismatch === 'wallet' ? await createContext(orm) : undefined;
        try {
          const reference = `mismatch-${randomUUID()}`;
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.WIN,
              referenceExternalTransactionId: reference,
            }),
          );
          const target = other ?? context;
          const bet = await target.useCase.execute(
            makeInput(target.walletId, target.playerId, {
              externalTransactionId: reference,
            }),
          );
          if (mismatch !== 'wallet') {
            const column =
              mismatch === 'player'
                ? 'player_id'
                : mismatch === 'currency'
                  ? 'currency'
                  : 'round_id';
            const value =
              mismatch === 'player'
                ? randomUUID()
                : mismatch === 'currency'
                  ? 'USD'
                  : `round-${randomUUID()}`;
            await context.em
              .getConnection()
              .execute(
                `UPDATE wager_transactions SET ${column} = ? WHERE id = ?`,
                [value, bet.transactionId],
              );
          }
          await new PendingReferenceRecoveryWorker(
            context.em,
            recoveryOptions,
          ).runBatch();
          const result = await context.useCase.resumePendingReference(
            pending.transactionId,
          );
          expect(result.kind).toBe('already_terminal');
          expect(result.transaction.status).toBe(
            WagerTransactionStatus.REJECTED,
          );
          expect(result.transaction.failureCode).toBe(
            WagerTransactionFailureCode.REFERENCE_CONTEXT_MISMATCH,
          );
          const ledger = await context.em
            .getConnection()
            .execute(
              'SELECT id FROM wallet_ledger_entries WHERE transaction_id = ?',
              [pending.transactionId],
            );
          expect(ledger).toEqual([]);
        } finally {
          await context.cleanup();
          if (other) await other.cleanup();
        }
      });
    }

    for (const referenceArrived of [false, true]) {
      it(`handles expired WIN with reference ${referenceArrived ? 'present' : 'absent'}`, async () => {
        const context = await createContext(orm);
        try {
          const reference = `ttl-win-bet-${randomUUID()}`;
          const input = makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.WIN,
            referenceExternalTransactionId: reference,
            money: { amount: '5.00', currency: 'BRL' },
          });
          const eventContext = createEventContext({
            correlationId: `original-${randomUUID()}`,
            causationId: 'original-message',
          });
          const pending = await context.useCase.execute(input, eventContext);
          const alias = `alias-${randomUUID()}`;
          await context.useCase.execute({ ...input, idempotencyKey: alias });
          await context.em.getConnection().execute(
            `UPDATE wager_pending_reference_jobs SET expires_at = clock_timestamp() - interval '1 second'
             WHERE transaction_id = ?`,
            [pending.transactionId],
          );
          if (referenceArrived) {
            await context.useCase.execute(
              makeInput(context.walletId, context.playerId, {
                externalTransactionId: reference,
              }),
            );
          }
          await new PendingReferenceRecoveryWorker(
            context.em,
            recoveryOptions,
          ).runBatch();
          const rows = (await context.em.getConnection().execute(
            `SELECT t.status, t.failure_code, t.result_balance_amount::text AS snapshot,
               (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
               (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger
             FROM wager_transactions t WHERE t.id = ?`,
            [pending.transactionId],
          )) as Array<{
            status: string;
            failure_code: string | null;
            snapshot: string;
            jobs: number;
            ledger: number;
          }>;
          expect(rows).toEqual([
            {
              status: referenceArrived ? 'PROCESSED' : 'REJECTED',
              failure_code: referenceArrived
                ? null
                : 'REFERENCE_NOT_FOUND_TIMEOUT',
              snapshot: referenceArrived ? '95.00' : '100.00',
              jobs: 0,
              ledger: referenceArrived ? 1 : 0,
            },
          ]);
          const events = (await context.em
            .getConnection()
            .execute(
              `SELECT event_type, correlation_id, causation_id FROM outbox_messages WHERE aggregate_id = ? ORDER BY event_type`,
              [pending.transactionId],
            )) as Array<{
            event_type: string;
            correlation_id: string;
            causation_id: string | null;
          }>;
          expect(events.map((event) => event.event_type)).toEqual([
            'WagerTransactionPendingReference',
            referenceArrived
              ? 'WagerTransactionProcessed'
              : 'WagerTransactionRejected',
          ]);
          expect(
            events.every(
              (event) =>
                event.correlation_id === eventContext.correlationId &&
                event.causation_id === eventContext.causationId,
            ),
          ).toBe(true);
          if (!referenceArrived) {
            await context.useCase.execute(
              makeInput(context.walletId, context.playerId, {
                externalTransactionId: reference,
              }),
            );
          }
          const replay = await context.useCase.execute({
            ...input,
            idempotencyKey: alias,
          });
          expect(replay.status).toBe(
            referenceArrived
              ? WagerTransactionStatus.PROCESSED
              : WagerTransactionStatus.REJECTED,
          );
          expect(replay.balance.toJSON().amount).toBe(
            referenceArrived ? '95.00' : '100.00',
          );
        } finally {
          await context.cleanup();
        }
      });
    }

    it('rejects ROLLBACK of a pending WIN without creating a chain', async () => {
      const context = await createContext(orm);
      try {
        const winId = `pending-win-${randomUUID()}`;
        const win = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: winId,
            kind: WagerTransactionKind.WIN,
            referenceExternalTransactionId: `missing-bet-${randomUUID()}`,
          }),
        );
        const rollback = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: winId,
          }),
        );
        expect(win.status).toBe(WagerTransactionStatus.PENDING_REFERENCE);
        expect(rollback.status).toBe(WagerTransactionStatus.REJECTED);
        expect(rollback.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_NOT_PROCESSED,
        );
        const counts = await context.readWalletAndCounts();
        expect(counts.ledgerCount).toBe(0);
        const jobs = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_pending_reference_jobs WHERE transaction_id IN (?, ?)',
            [win.transactionId, rollback.transactionId],
          );
        expect(jobs).toEqual([{ transaction_id: win.transactionId }]);
      } finally {
        await context.cleanup();
      }
    });

    it('does not expire WIN while an uncommitted reference holds its wallet lock', async () => {
      const context = await createContext(orm);
      const holder = createUseCaseContext(orm);
      const worker = new PendingReferenceRecoveryWorker(
        orm.em,
        recoveryOptions,
      );
      let release!: () => void;
      let ready!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const inserted = new Promise<void>((resolve) => (ready = resolve));
      let referenceTransaction: Promise<void> | undefined;
      try {
        const reference = `race-bet-${randomUUID()}`;
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.WIN,
            referenceExternalTransactionId: reference,
            money: { amount: '5.00', currency: 'BRL' },
          }),
        );
        await context.em
          .getConnection()
          .execute(
            "UPDATE wager_pending_reference_jobs SET expires_at = clock_timestamp() - interval '1 second' WHERE transaction_id = ?",
            [pending.transactionId],
          );
        referenceTransaction = holder.transactionManager.runInTransaction(
          async () => {
            await holder.useCase.execute(
              makeInput(context.walletId, context.playerId, {
                externalTransactionId: reference,
              }),
            );
            ready();
            await gate;
          },
        );
        await inserted;
        await worker.runBatch();
        const waiting = await context.em.getConnection().execute(
          `SELECT t.status, j.status AS job_status FROM wager_transactions t
           JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id WHERE t.id = ?`,
          [pending.transactionId],
        );
        expect(waiting).toEqual([
          { status: 'PENDING_REFERENCE', job_status: 'READY' },
        ]);
        release();
        await referenceTransaction;
        await worker.runBatch();
        const completed = await context.useCase.resumePendingReference(
          pending.transactionId,
        );
        expect(completed.transaction.status).toBe(
          WagerTransactionStatus.PROCESSED,
        );
        expect(completed.transaction.balance.toJSON().amount).toBe('95.00');
        expect((await context.readWalletAndCounts()).ledgerCount).toBe(2);
      } finally {
        release();
        if (referenceTransaction) await referenceTransaction;
        await context.cleanup();
      }
    });

    it('keeps timeout terminal when a reference waits behind the worker wallet lock', async () => {
      const context = await createContext(orm);
      const contender = createUseCaseContext(orm);
      const worker = new PendingReferenceRecoveryWorker(
        orm.em,
        recoveryOptions,
      );
      let release!: () => void;
      let claimed!: (pid: number) => void;
      let contenderStarted!: (pid: number) => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const workerLocked = new Promise<number>(
        (resolve) => (claimed = resolve),
      );
      const contenderPid = new Promise<number>(
        (resolve) => (contenderStarted = resolve),
      );
      let runningWorker: Promise<void> | undefined;
      let arrivingBet: Promise<unknown> | undefined;
      const originalLock =
        // oxlint-disable-next-line typescript/unbound-method -- Called with its original receiver.
        MikroOrmPendingReferenceJobRepository.prototype.lockClaim;
      const lockSpy = spyOn(
        MikroOrmPendingReferenceJobRepository.prototype,
        'lockClaim',
      ).mockImplementationOnce(async function (
        this: MikroOrmPendingReferenceJobRepository,
        claim,
      ) {
        const locked = await originalLock.call(this, claim);
        if (!locked) throw new Error('Expected worker claim');
        const tx = this['em'].getTransactionContext();
        if (!tx) throw new Error('Worker transaction missing');
        const rows = (await this['em']
          .getConnection()
          .execute('SELECT pg_backend_pid() AS pid', [], 'all', tx)) as Array<{
          pid: number;
        }>;
        claimed(rows[0].pid);
        await gate;
        return locked;
      });
      try {
        const reference = `race-bet-${randomUUID()}`;
        const input = makeInput(context.walletId, context.playerId, {
          kind: WagerTransactionKind.WIN,
          referenceExternalTransactionId: reference,
        });
        const pending = await context.useCase.execute(input);
        const alias = `race-alias-${randomUUID()}`;
        await context.useCase.execute({ ...input, idempotencyKey: alias });
        await context.em
          .getConnection()
          .execute(
            "UPDATE wager_pending_reference_jobs SET expires_at = clock_timestamp() - interval '1 second' WHERE transaction_id = ?",
            [pending.transactionId],
          );
        runningWorker = worker.runBatch();
        const workerPid = await workerLocked;
        const walletRepository = new Proxy(contender.walletRepository, {
          get(target, property, receiver) {
            if (property === 'findByIdForUpdate') {
              return async (id: string) => {
                const tx = contender.em.getTransactionContext();
                if (!tx) throw new Error('Contender transaction missing');
                const rows = (await contender.em
                  .getConnection()
                  .execute(
                    'SELECT pg_backend_pid() AS pid',
                    [],
                    'all',
                    tx,
                  )) as Array<{ pid: number }>;
                contenderStarted(rows[0].pid);
                return target.findByIdForUpdate(id);
              };
            }
            return Reflect.get(target, property, receiver);
          },
        });
        const contenderUseCase = new ProcessWagerTransactionUseCase(
          walletRepository,
          contender.ledgerRepository,
          contender.transactionRepository,
          contender.outboxRepository,
          contender.transactionManager,
        );
        arrivingBet = contenderUseCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: reference,
          }),
        );
        const pid = await contenderPid;
        expect(pid).not.toBe(workerPid);
        const deadline = Date.now() + 5000;
        let blocked = false;
        while (Date.now() < deadline) {
          const rows = (await orm.em
            .fork()
            .getConnection()
            .execute('SELECT ? = ANY(pg_blocking_pids(?)) AS blocked', [
              workerPid,
              pid,
            ])) as Array<{ blocked: boolean }>;
          if (rows[0].blocked) {
            blocked = true;
            break;
          }
        }
        expect(blocked).toBe(true);
        release();
        await runningWorker;
        await arrivingBet;
        const replay = await context.useCase.execute({
          ...input,
          idempotencyKey: alias,
        });
        expect(replay.status).toBe(WagerTransactionStatus.REJECTED);
        expect(replay.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_NOT_FOUND_TIMEOUT,
        );
        expect(replay.balance.toJSON().amount).toBe('100.00');
        const counts = await context.readWalletAndCounts();
        expect(counts.wallet?.balance.toJSON().amount).toBe('90.00');
        expect(counts.ledgerCount).toBe(1);
        const jobs = await context.em
          .getConnection()
          .execute(
            'SELECT transaction_id FROM wager_pending_reference_jobs WHERE transaction_id = ?',
            [pending.transactionId],
          );
        expect(jobs).toEqual([]);
      } finally {
        release();
        if (runningWorker) await runningWorker;
        if (arrivingBet) await arrivingBet;
        lockSpy.mockRestore();
        await context.cleanup();
      }
    }, 15000);

    for (const stage of ['outbox', 'job'] as const) {
      it(`rolls back WIN completion, credit and job removal when ${stage} fails`, async () => {
        const context = await createContext(orm);
        const transactionIds: string[] = [];
        const record = async () => {
          const tx = context.em.getTransactionContext();
          if (!tx) throw new Error('Transaction missing');
          const rows = (await context.em
            .getConnection()
            .execute(
              'SELECT txid_current()::text AS id',
              [],
              'all',
              tx,
            )) as Array<{ id: string }>;
          transactionIds.push(rows[0].id);
        };
        try {
          const reference = `atomic-win-${randomUUID()}`;
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.WIN,
              referenceExternalTransactionId: reference,
              money: { amount: '5.00', currency: 'BRL' },
            }),
          );
          await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: reference,
            }),
          );
          const before = await context.readWalletAndCounts();
          const transactionRepository = new Proxy(
            context.transactionRepository,
            {
              get(target, property, receiver) {
                if (property === 'removePendingReferenceJob') {
                  return async (id: string) => {
                    await record();
                    await target.removePendingReferenceJob(id);
                    if (stage === 'job')
                      throw new Error('injected job failure');
                  };
                }
                return Reflect.get(target, property, receiver);
              },
            },
          );
          const outboxRepository = new Proxy(context.outboxRepository, {
            get(target, property, receiver) {
              if (property === 'save') {
                return async (event: OutboxMessage) => {
                  await record();
                  await target.save(event);
                  if (stage === 'outbox') {
                    await context.transactionManager.flush();
                    throw new Error('injected outbox failure');
                  }
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const useCase = new ProcessWagerTransactionUseCase(
            context.walletRepository,
            context.ledgerRepository,
            transactionRepository,
            outboxRepository,
            context.transactionManager,
          );
          const error = await captureRejection(
            context.transactionManager.runInTransaction(async () => {
              await record();
              await useCase.resumePendingReference(pending.transactionId);
            }),
          );
          expect(error.message).toBe(`injected ${stage} failure`);
          expect(new Set(transactionIds).size).toBe(1);
          expect(transactionIds.length).toBeGreaterThan(1);
          const after = await context.readWalletAndCounts();
          expect(after.wallet?.balance.toJSON()).toEqual(
            before.wallet?.balance.toJSON(),
          );
          expect(after.ledgerCount).toBe(before.ledgerCount);
          expect(after.outboxCount).toBe(before.outboxCount);
          const state = await context.em.getConnection().execute(
            `SELECT t.status, j.status AS job_status FROM wager_transactions t
             JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id WHERE t.id = ?`,
            [pending.transactionId],
          );
          expect(state).toEqual([
            { status: 'PENDING_REFERENCE', job_status: 'READY' },
          ]);
          await new PendingReferenceRecoveryWorker(
            orm.em,
            recoveryOptions,
          ).runBatch();
          const completed = await context.useCase.resumePendingReference(
            pending.transactionId,
          );
          expect(completed.transaction.status).toBe(
            WagerTransactionStatus.PROCESSED,
          );
          expect(completed.transaction.balance.toJSON().amount).toBe('95.00');
          expect((await context.readWalletAndCounts()).ledgerCount).toBe(2);
        } finally {
          await context.cleanup();
        }
      });
    }

    it('uses the database TTL only after rechecking the reference', async () => {
      const context = await createContext(orm);
      const worker = new PendingReferenceRecoveryWorker(
        context.em,
        recoveryOptions,
      );
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'late-bet',
          }),
        );
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs
           SET expires_at = clock_timestamp() - interval '1 second'
           WHERE transaction_id = ?`,
          [pending.transactionId],
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'late-bet',
          }),
        );
        await worker.runBatch();
        const resumed = await context.useCase.resumePendingReference(
          pending.transactionId,
        );
        expect(resumed.transaction.status).toBe(
          WagerTransactionStatus.PROCESSED,
        );

        const absent = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'never-arrived',
          }),
        );
        await context.em.getConnection().execute(
          `UPDATE wager_pending_reference_jobs
           SET expires_at = clock_timestamp() - interval '1 second'
           WHERE transaction_id = ?`,
          [absent.transactionId],
        );
        await worker.runBatch();
        const rejected = await context.useCase.resumePendingReference(
          absent.transactionId,
        );
        expect(rejected.transaction.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_NOT_FOUND_TIMEOUT,
        );
      } finally {
        await context.cleanup();
      }
    });

    it('claims three jobs concurrently on independent PostgreSQL connections', async () => {
      const contexts = await Promise.all(
        Array.from({ length: 3 }, () => createContext(orm)),
      );
      const workers = Array.from({ length: 3 }, () =>
        createUseCaseContext(orm),
      );
      let arrive!: () => void;
      const allClaimed = new Promise<void>((resolve) => (arrive = resolve));
      let timedOut = false;
      const deadline = setTimeout(() => {
        timedOut = true;
        arrive();
      }, 5000);
      let arrivals = 0;
      try {
        const pending = await Promise.all(
          contexts.map((context, index) =>
            context.useCase.execute(
              makeInput(context.walletId, context.playerId, {
                kind: WagerTransactionKind.REFUND,
                referenceExternalTransactionId: `independent-${index}`,
              }),
            ),
          ),
        );
        const claims = await Promise.all(
          workers.map((worker) =>
            worker.transactionManager.runInTransaction(async () => {
              const transaction = worker.em.getTransactionContext();
              if (!transaction) throw new Error('Missing claim transaction');
              const rows = (await worker.em
                .getConnection()
                .execute(
                  'SELECT pg_backend_pid() AS pid',
                  [],
                  'all',
                  transaction,
                )) as Array<{ pid: number }>;
              let selected;
              try {
                selected = await new MikroOrmPendingReferenceJobRepository(
                  worker.em,
                ).claimNext(recoveryPolicy);
              } finally {
                arrivals++;
                if (arrivals === 3) arrive();
              }
              await allClaimed;
              if (!selected || selected.kind !== 'claimed') {
                throw new Error('Expected independent claim');
              }
              return { pid: rows[0].pid, claim: selected.claim };
            }),
          ),
        );
        expect(timedOut).toBe(false);
        expect(new Set(claims.map((item) => item.pid)).size).toBe(3);
        expect(new Set(claims.map((item) => item.claim.transactionId))).toEqual(
          new Set(pending.map((item) => item.transactionId)),
        );
      } finally {
        clearTimeout(deadline);
        for (const context of contexts) await context.cleanup();
      }
    }, 15000);

    it('runs three workers with competing REFUND and ROLLBACK exactly once', async () => {
      const context = await createContext(orm);
      const workers = Array.from(
        { length: 3 },
        () => new PendingReferenceRecoveryWorker(orm.em, recoveryOptions),
      );
      try {
        const inputs = [
          WagerTransactionKind.REFUND,
          WagerTransactionKind.ROLLBACK,
        ];
        const pending = await Promise.all(
          inputs.map((kind) =>
            context.useCase.execute(
              makeInput(context.walletId, context.playerId, {
                kind,
                referenceExternalTransactionId: 'reversal-bet',
              }),
            ),
          ),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'reversal-bet',
          }),
        );
        await Promise.all(workers.map((worker) => worker.runBatch()));
        await workers[0].runBatch();
        const results = await Promise.all(
          pending.map((item) =>
            context.useCase.resumePendingReference(item.transactionId),
          ),
        );
        expect(
          results.map((result) => result.transaction.status).sort(),
        ).toEqual([
          WagerTransactionStatus.PROCESSED,
          WagerTransactionStatus.REJECTED,
        ]);
        expect(
          (await context.readWalletAndCounts()).wallet?.balance.toJSON().amount,
        ).toBe('100.00');
      } finally {
        await context.cleanup();
      }
    });

    for (const stage of ['outer', 'outbox', 'job'] as const) {
      it(`rolls back the financial changes and job when ${stage} fails`, async () => {
        const context = await createContext(orm);
        const jobs = new MikroOrmPendingReferenceJobRepository(context.em);
        const transactionIds: string[] = [];
        const captureTransactionId = async () => {
          const transaction = context.em.getTransactionContext();
          if (!transaction) throw new Error('Expected transaction');
          const rows = (await context.em
            .getConnection()
            .execute(
              'SELECT txid_current()::text AS id',
              [],
              'all',
              transaction,
            )) as Array<{ id: string }>;
          transactionIds.push(rows[0].id);
        };
        try {
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.REFUND,
              referenceExternalTransactionId: `atomic-${stage}`,
            }),
          );
          await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: `atomic-${stage}`,
            }),
          );
          const before = await context.readWalletAndCounts();
          const selected = await context.transactionManager.runInTransaction(
            () => jobs.claimNext(recoveryPolicy),
          );
          if (!selected || selected.kind !== 'claimed')
            throw new Error('Expected claim');
          const transactionRepository = new Proxy(
            context.transactionRepository,
            {
              get(target, property, receiver) {
                if (property === 'save') {
                  return async (transaction: WagerTransaction) => {
                    await captureTransactionId();
                    await target.save(transaction);
                  };
                }
                if (property === 'removePendingReferenceJob') {
                  return async (id: string) => {
                    await captureTransactionId();
                    await target.removePendingReferenceJob(id);
                    if (stage === 'job') throw new Error('job failure');
                  };
                }
                return Reflect.get(target, property, receiver);
              },
            },
          );
          const walletRepository = new Proxy(context.walletRepository, {
            get(target, property, receiver) {
              if (property === 'save') {
                return async (wallet: Wallet) => {
                  await captureTransactionId();
                  await target.save(wallet);
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const ledgerRepository = new Proxy(context.ledgerRepository, {
            get(target, property, receiver) {
              if (property === 'save') {
                return async (entry: WalletLedgerEntry) => {
                  await captureTransactionId();
                  await target.save(entry);
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const outboxRepository = new Proxy(context.outboxRepository, {
            get(target, property, receiver) {
              if (property === 'save') {
                return async (event: OutboxMessage) => {
                  await captureTransactionId();
                  await target.save(event);
                  if (stage === 'outbox') throw new Error('outbox failure');
                };
              }
              return Reflect.get(target, property, receiver);
            },
          });
          const useCase = new ProcessWagerTransactionUseCase(
            walletRepository,
            ledgerRepository,
            transactionRepository,
            outboxRepository,
            context.transactionManager,
          );
          const failure = await captureRejection(
            context.transactionManager.runInTransaction(async () => {
              await captureTransactionId();
              expect(await jobs.lockClaim(selected.claim)).not.toBeNull();
              await useCase.resumePendingReference(pending.transactionId);
              throw new Error('outer failure');
            }),
          );
          expect(failure.message).toBe(`${stage} failure`);
          expect(new Set(transactionIds).size).toBe(1);
          expect(transactionIds.length).toBeGreaterThan(1);
          const after = await context.readWalletAndCounts();
          expect(after.wallet?.balance.toJSON()).toEqual(
            before.wallet?.balance.toJSON(),
          );
          expect(after.wallet?.version).toBe(before.wallet?.version);
          expect(after.ledgerCount).toBe(before.ledgerCount);
          expect(after.outboxCount).toBe(before.outboxCount);
          const state = (await context.em.getConnection().execute(
            `SELECT t.status, t.result_balance_amount, j.status AS job_status
             FROM wager_transactions t JOIN wager_pending_reference_jobs j
               ON j.transaction_id = t.id WHERE t.id = ?`,
            [pending.transactionId],
          )) as Array<{
            status: string;
            result_balance_amount: string;
            job_status: string;
          }>;
          expect(state[0]).toEqual({
            status: 'PENDING_REFERENCE',
            result_balance_amount: '100.00',
            job_status: 'RUNNING',
          });
          const recorded = await context.transactionManager.runInTransaction(
            () =>
              jobs.recordFailure(
                selected.claim,
                'injected',
                false,
                recoveryPolicy,
              ),
          );
          expect(recorded).toBe(true);
          await context.em.getConnection().execute(
            `UPDATE wager_pending_reference_jobs SET next_attempt_at = clock_timestamp()
             WHERE transaction_id = ?`,
            [pending.transactionId],
          );
          await new PendingReferenceRecoveryWorker(
            context.em,
            recoveryOptions,
          ).runBatch();
          expect(
            (
              await context.useCase.resumePendingReference(
                pending.transactionId,
              )
            ).transaction.status,
          ).toBe(WagerTransactionStatus.PROCESSED);
        } finally {
          await context.cleanup();
        }
      });
    }

    for (const stage of ['claim', 'before-commit', 'after-commit'] as const) {
      it(`recovers after a real process crash at ${stage}`, async () => {
        const context = await createContext(orm);
        const worker = new PendingReferenceRecoveryWorker(
          context.em,
          recoveryOptions,
        );
        try {
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.REFUND,
              referenceExternalTransactionId: `crash-${stage}`,
            }),
          );
          await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: `crash-${stage}`,
            }),
          );
          const claim = await crashPendingReferenceProcess(stage);
          expect(claim.transactionId).toBe(pending.transactionId);
          if (stage !== 'after-commit') {
            const state = (await context.em.getConnection().execute(
              `SELECT t.status, j.status AS job_status FROM wager_transactions t
               JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id
               WHERE t.id = ?`,
              [pending.transactionId],
            )) as Array<{ status: string; job_status: string }>;
            expect(state[0]).toEqual({
              status: 'PENDING_REFERENCE',
              job_status: 'RUNNING',
            });
            await context.em.getConnection().execute(
              `UPDATE wager_pending_reference_jobs SET lease_until = clock_timestamp() - interval '1 second'
               WHERE transaction_id = ?`,
              [pending.transactionId],
            );
            await worker.runBatch();
            expect(
              await context.transactionManager.runInTransaction(() =>
                new MikroOrmPendingReferenceJobRepository(
                  context.em,
                ).recordFailure(claim, 'late failure', false, recoveryPolicy),
              ),
            ).toBe(false);
            await context.em.getConnection().execute(
              `UPDATE wager_pending_reference_jobs SET next_attempt_at = clock_timestamp()
               WHERE transaction_id = ?`,
              [pending.transactionId],
            );
          } else {
            expect(
              await context.transactionManager.runInTransaction(() =>
                new MikroOrmPendingReferenceJobRepository(
                  context.em,
                ).recordFailure(
                  claim,
                  'commit response lost',
                  false,
                  recoveryPolicy,
                ),
              ),
            ).toBe(false);
          }
          await worker.runBatch();
          const resumed = await context.useCase.resumePendingReference(
            pending.transactionId,
          );
          expect(resumed.transaction.status).toBe(
            WagerTransactionStatus.PROCESSED,
          );
          const state = await context.readWalletAndCounts();
          expect(state.wallet?.balance.toJSON().amount).toBe('100.00');
          expect(state.ledgerCount).toBe(2);
          expect(state.outboxCount).toBe(5);
        } finally {
          await context.cleanup();
        }
      }, 45000);
    }

    it('backfills missing contexts as blocked and recoverable contexts as ready', async () => {
      const em = orm.em.fork({ clear: true });
      const schema = `pending_job_test_${randomUUID().replace(/-/g, '')}`;
      const withContext = randomUUID();
      const withoutContext = randomUUID();
      const error = await captureRejection(
        em.transactional(async (transactionalEm) => {
          const transaction = transactionalEm.getTransactionContext();
          if (!transaction)
            throw new Error('Migration test requires a transaction');
          const execute = (sql: string, params: unknown[] = []) =>
            transactionalEm
              .getConnection()
              .execute(sql, params, 'all', transaction);
          await execute(`CREATE SCHEMA "${schema}"`);
          await execute(`SET LOCAL search_path TO "${schema}"`);
          await execute(
            'CREATE TABLE wager_transactions (id uuid primary key, wallet_id uuid not null, status text not null)',
          );
          await execute(
            'CREATE TABLE wager_pending_reference_contexts (transaction_id uuid primary key)',
          );
          await execute(
            `INSERT INTO wager_transactions VALUES (?, ?, 'PENDING_REFERENCE'), (?, ?, 'PENDING_REFERENCE')`,
            [withContext, randomUUID(), withoutContext, randomUUID()],
          );
          await execute(
            'INSERT INTO wager_pending_reference_contexts VALUES (?)',
            [withContext],
          );
          const migration = new Migration20261128180000_pending_reference_jobs(
            orm.driver,
            orm.config,
          );
          migration.up();
          for (const query of migration.getQueries()) {
            if (typeof query !== 'string')
              throw new Error('Expected migration SQL');
            await execute(query);
          }
          const rows = (await execute(
            'SELECT transaction_id, status, blocked_reason FROM wager_pending_reference_jobs',
          )) as Array<{
            transaction_id: string;
            status: string;
            blocked_reason: string | null;
          }>;
          expect(
            rows.find((row) => row.transaction_id === withContext),
          ).toEqual({
            transaction_id: withContext,
            status: 'READY',
            blocked_reason: null,
          });
          expect(
            rows.find((row) => row.transaction_id === withoutContext),
          ).toEqual({
            transaction_id: withoutContext,
            status: 'BLOCKED',
            blocked_reason: 'MISSING_PENDING_REFERENCE_CONTEXT',
          });
          throw new Error('rollback isolated migration test');
        }),
      );
      expect(error.message).toBe('rollback isolated migration test');
    });

    it('backfills only unambiguous original contexts in the new migration', async () => {
      const em = orm.em.fork({ clear: true });
      const schema = `pending_context_test_${randomUUID().replace(/-/g, '')}`;
      const [withContext, withoutContext, ambiguous] = [
        randomUUID(),
        randomUUID(),
        randomUUID(),
      ];
      const error = await captureRejection(
        em.transactional(async (transactionalEm) => {
          const transaction = transactionalEm.getTransactionContext();
          if (!transaction)
            throw new Error('Migration test requires a transaction');
          const execute = (sql: string, params: unknown[] = []) =>
            transactionalEm
              .getConnection()
              .execute(sql, params, 'all', transaction);
          await execute(`CREATE SCHEMA "${schema}"`);
          await execute(`SET LOCAL search_path TO "${schema}"`);
          await execute(
            'CREATE TABLE wager_transactions (id uuid primary key, status text not null)',
          );
          await execute(`CREATE TABLE outbox_messages (
          aggregate_id text, aggregate_type text, event_type text,
          correlation_id varchar(255), causation_id varchar(255)
        )`);
          await execute(
            `INSERT INTO wager_transactions (id, status)
           VALUES (?, 'PENDING_REFERENCE'), (?, 'PENDING_REFERENCE'), (?, 'PENDING_REFERENCE')`,
            [withContext, withoutContext, ambiguous],
          );
          await execute(
            `INSERT INTO outbox_messages VALUES
            (?, 'WagerTransaction', 'WagerTransactionPendingReference', 'original', NULL),
            (?, 'WagerTransaction', 'WagerTransactionPendingReference', 'ambiguous-1', 'first'),
            (?, 'WagerTransaction', 'WagerTransactionPendingReference', 'ambiguous-2', 'second')`,
            [withContext, ambiguous, ambiguous],
          );
          const migration =
            new Migration20261128170000_pending_reference_context(
              orm.driver,
              orm.config,
            );
          migration.up();
          for (const query of migration.getQueries()) {
            if (typeof query !== 'string')
              throw new Error('Expected migration SQL');
            await execute(query);
          }
          const rows = await execute(
            'SELECT transaction_id, correlation_id, causation_id FROM wager_pending_reference_contexts',
          );
          expect(rows).toEqual([
            {
              transaction_id: withContext,
              correlation_id: 'original',
              causation_id: null,
            },
          ]);
          throw new Error('rollback isolated migration test');
        }),
      );
      expect(error.message).toBe('rollback isolated migration test');
    });

    it('resumes one pending transaction exactly once across two instances', async () => {
      const context = await createContext(orm);
      const other = createUseCaseContext(orm);
      const barrier = new TwoPartyBarrier();
      try {
        const input = makeInput(context.walletId, context.playerId, {
          kind: WagerTransactionKind.REFUND,
          externalTransactionId: randomUUID(),
          referenceExternalTransactionId: 'later-bet',
        });
        const pending = await context.useCase.execute(
          input,
          createEventContext({
            correlationId: 'original-correlation',
            causationId: 'original-causation',
          }),
        );
        const missing = await context.useCase.resumePendingReference(
          pending.transactionId,
        );
        expect(missing.kind).toBe('still_missing');
        expect(missing.transaction.balance.toJSON().amount).toBe('100.00');
        expect((await context.readWalletAndCounts()).outboxCount).toBe(1);
        const bet = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'later-bet',
          }),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.WIN,
            money: { amount: '20.00', currency: 'BRL' },
          }),
        );

        const [first, second] = await Promise.all([
          synchronizedWalletUseCase(context, barrier).resumePendingReference(
            pending.transactionId,
          ),
          synchronizedWalletUseCase(other, barrier).resumePendingReference(
            pending.transactionId,
          ),
        ]);
        expect([first.kind, second.kind].sort()).toEqual([
          'already_terminal',
          'processed',
        ]);
        expect(barrier.arrivalCount).toBe(2);
        const persisted = await context.readWalletAndCounts();
        expect(persisted.wallet?.balance.toJSON().amount).toBe('120.00');
        expect(persisted.wallet?.version).toBe(4);
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(3);
        expect(persisted.outboxCount).toBe(7);
        const fresh = orm.em.fork({ clear: true });
        const row = await fresh.findOneOrFail(WagerTransactionEntity, {
          id: pending.transactionId,
        });
        expect(row.status).toBe('PROCESSED');
        expect(row.referenceTransactionId).toBe(bet.transactionId);
        expect(row.resultBalanceAmount).toBe('120.00');
        const entry = await fresh.findOneOrFail(WalletLedgerEntryEntity, {
          transactionId: pending.transactionId,
        });
        expect({
          direction: entry.direction,
          amount: entry.amount,
          balanceBefore: entry.balanceBefore,
          balanceAfter: entry.balanceAfter,
        }).toEqual({
          direction: 'CREDIT',
          amount: '10.00',
          balanceBefore: '110.00',
          balanceAfter: '120.00',
        });
        const events = await fresh.find(OutboxMessageEntity, {
          correlationId: 'original-correlation',
        });
        expect(events.map((event) => event.eventType).sort()).toEqual([
          'WagerTransactionPendingReference',
          'WagerTransactionProcessed',
          'WalletBalanceChanged',
        ]);
        for (const event of events) {
          expect(event.causationId).toBe('original-causation');
          expect(event.payload).toMatchObject({
            correlationId: 'original-correlation',
            causationId: 'original-causation',
          });
        }
        const processedEvent = events.find(
          (event) => event.eventType === 'WagerTransactionProcessed',
        );
        expect(processedEvent?.payload).toMatchObject({
          data: {
            transactionId: pending.transactionId,
            referenceTransactionId: bet.transactionId,
            resultBalance: { amount: '120.00', currency: 'BRL' },
          },
        });
        const balanceEvent = events.find(
          (event) => event.eventType === 'WalletBalanceChanged',
        );
        expect(balanceEvent?.payload).toMatchObject({
          data: {
            transactionId: pending.transactionId,
            direction: 'CREDIT',
            balanceBefore: { amount: '110.00', currency: 'BRL' },
            balanceAfter: { amount: '120.00', currency: 'BRL' },
          },
        });
        const replay = await context.useCase.execute(input);
        expect(replay.idempotentReplay).toBe(true);
        expect(replay.transactionId).toBe(pending.transactionId);
        expect(replay.balance.toJSON().amount).toBe('120.00');
        expect(
          await captureRejection(
            context.useCase.execute({
              ...input,
              money: { amount: '11.00', currency: 'BRL' },
            }),
          ),
        ).toBeInstanceOf(IdempotencyConflictError);
      } finally {
        await context.cleanup();
      }
    });

    it('rejects a pending reference without inventing causation or creating a chain', async () => {
      const context = await createContext(orm);
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: 'pending-refund',
          }),
          createEventContext({ correlationId: 'no-causation' }),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            externalTransactionId: 'pending-refund',
            referenceExternalTransactionId: 'missing-bet',
          }),
        );
        const resumed = await context.useCase.resumePendingReference(
          pending.transactionId,
        );
        expect(resumed.kind).toBe('rejected');
        expect(resumed.transaction.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_NOT_PROCESSED,
        );
        const persisted = await context.readWalletAndCounts();
        expect(persisted.wallet?.balance.toJSON().amount).toBe('100.00');
        expect(persisted.wallet?.version).toBe(1);
        expect(persisted.ledgerCount).toBe(0);
        const fresh = orm.em.fork({ clear: true });
        const rejection = await fresh.findOneOrFail(OutboxMessageEntity, {
          aggregateId: pending.transactionId,
          eventType: 'WagerTransactionRejected',
        });
        expect(rejection.correlationId).toBe('no-causation');
        expect(rejection.causationId).toBeNull();
        expect(rejection.payload).not.toHaveProperty('causationId');
      } finally {
        await context.cleanup();
      }
    });

    it('refuses to resume when the original context is missing', async () => {
      const context = await createContext(orm);
      try {
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'later-bet',
          }),
        );
        await context.em
          .getConnection()
          .execute(
            'DELETE FROM wager_pending_reference_contexts WHERE transaction_id = ?',
            [pending.transactionId],
          );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'later-bet',
          }),
        );
        expect(
          (
            await captureRejection(
              context.useCase.resumePendingReference(pending.transactionId),
            )
          ).message,
        ).toContain('Pending reference context');
        const persisted = await context.readWalletAndCounts();
        expect(persisted.wallet?.balance.toJSON().amount).toBe('90.00');
        expect(persisted.ledgerCount).toBe(1);
        expect(persisted.outboxCount).toBe(3);
        const row = await orm.em
          .fork({ clear: true })
          .findOneOrFail(WagerTransactionEntity, { id: pending.transactionId });
        expect(row.status).toBe('PENDING_REFERENCE');
        expect(row.resultBalanceAmount).toBe('100.00');
      } finally {
        await context.cleanup();
      }
    });

    for (const change of [
      { name: 'kind', path: '{data,kind}', value: 'REFUND' },
      { name: 'amount', path: '{data,money,amount}', value: '5.01' },
      { name: 'wallet', path: '{data,walletId}', value: randomUUID() },
      { name: 'provider', path: '{data,providerId}', value: 'other-provider' },
      { name: 'context correlation', path: '', value: 'different-correlation' },
      { name: 'context causation', path: '', value: 'different-causation' },
      { name: 'missing event', path: '', value: '' },
    ]) {
      it(`blocks pending WIN recovery with inconsistent ${change.name}`, async () => {
        const context = await createContext(orm);
        try {
          const reference = `integrity-bet-${randomUUID()}`;
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.WIN,
              referenceExternalTransactionId: reference,
              money: { amount: '5.00', currency: 'BRL' },
            }),
            createEventContext({
              correlationId: 'original',
              causationId: 'cause',
            }),
          );
          await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: reference,
            }),
          );
          if (change.name === 'missing event') {
            await context.em.getConnection().execute(
              `DELETE FROM outbox_messages
               WHERE aggregate_id = ? AND event_type = 'WagerTransactionPendingReference'`,
              [pending.transactionId],
            );
          } else if (change.name.startsWith('context')) {
            const column =
              change.name === 'context correlation'
                ? 'correlation_id'
                : 'causation_id';
            await context.em
              .getConnection()
              .execute(
                `UPDATE wager_pending_reference_contexts SET ${column} = ? WHERE transaction_id = ?`,
                [change.value, pending.transactionId],
              );
          } else {
            await context.em.getConnection().execute(
              `UPDATE outbox_messages
               SET payload = jsonb_set(payload, ?::text[], to_jsonb(?::text))
               WHERE aggregate_id = ? AND event_type = 'WagerTransactionPendingReference'`,
              [change.path, change.value, pending.transactionId],
            );
          }
          const error = await captureRejection(
            context.useCase.resumePendingReference(pending.transactionId),
          );
          expect(error.message).toContain(
            'Pending reference event or context inconsistent',
          );
          await new PendingReferenceRecoveryWorker(
            orm.em,
            recoveryOptions,
          ).runBatch();
          const rows = await orm.em
            .fork()
            .getConnection()
            .execute(
              `SELECT t.status, t.result_balance_amount::text AS snapshot, w.balance::text AS balance,
               j.status AS job_status, j.blocked_reason,
               (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger,
               (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text AND o.event_type IN ('WagerTransactionProcessed', 'WagerTransactionRejected')) AS terminal_events
             FROM wager_transactions t JOIN wallets w ON w.id = t.wallet_id
             JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id WHERE t.id = ?`,
              [pending.transactionId],
            );
          expect(rows).toEqual([
            {
              status: 'PENDING_REFERENCE',
              snapshot: '100.00',
              balance: '90.00',
              job_status: 'BLOCKED',
              blocked_reason: 'INCONSISTENT_PENDING_REFERENCE_HISTORY',
              ledger: 0,
              terminal_events: 0,
            },
          ]);
        } finally {
          await context.cleanup();
        }
      });
    }

    it('resumes WIN using a published, consistent pending event', async () => {
      const context = await createContext(orm);
      try {
        const reference = `published-bet-${randomUUID()}`;
        const pending = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.WIN,
            referenceExternalTransactionId: reference,
          }),
        );
        await context.em.getConnection().execute(
          `UPDATE outbox_messages SET published_at = clock_timestamp()
           WHERE aggregate_id = ? AND event_type = 'WagerTransactionPendingReference'`,
          [pending.transactionId],
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: reference,
          }),
        );
        await new PendingReferenceRecoveryWorker(
          orm.em,
          recoveryOptions,
        ).runBatch();
        const result = await context.useCase.resumePendingReference(
          pending.transactionId,
        );
        expect(result.kind).toBe('already_terminal');
        expect(result.transaction.status).toBe(
          WagerTransactionStatus.PROCESSED,
        );
        expect((await context.readWalletAndCounts()).ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back a newly created pending transaction when its context write fails', async () => {
      const context = await createContext(orm);
      try {
        const transactionRepository = new Proxy(context.transactionRepository, {
          get(target, property, receiver) {
            if (property === 'savePendingReferenceContext') {
              return async (
                id: string,
                eventContext: import('../../src/domain/messaging/events/event-context').EventContext,
              ) => {
                await target.savePendingReferenceContext(id, eventContext);
                throw new Error('forced context failure');
              };
            }
            return Reflect.get(target, property, receiver);
          },
        });
        const failing = new ProcessWagerTransactionUseCase(
          context.walletRepository,
          context.ledgerRepository,
          transactionRepository,
          context.outboxRepository,
          context.transactionManager,
        );
        expect(
          (
            await captureRejection(
              failing.execute(
                makeInput(context.walletId, context.playerId, {
                  kind: WagerTransactionKind.REFUND,
                  referenceExternalTransactionId: 'missing',
                }),
              ),
            )
          ).message,
        ).toBe('forced context failure');
        const persisted = await context.readWalletAndCounts();
        expect(persisted.transactionCount).toBe(0);
        expect(persisted.ledgerCount).toBe(0);
        expect(persisted.outboxCount).toBe(0);
        expect(persisted.wallet?.balance.toJSON().amount).toBe('100.00');
      } finally {
        await context.cleanup();
      }
    });

    it('serializes pending REFUND and ROLLBACK of the same BET', async () => {
      const context = await createContext(orm);
      const other = createUseCaseContext(orm);
      const barrier = new TwoPartyBarrier();
      try {
        const refund = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'reference',
          }),
        );
        const rollback = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: 'reference',
          }),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'reference',
          }),
        );
        const results = await Promise.all([
          synchronizedWalletUseCase(context, barrier).resumePendingReference(
            refund.transactionId,
          ),
          synchronizedWalletUseCase(other, barrier).resumePendingReference(
            rollback.transactionId,
          ),
        ]);
        expect(results.map((result) => result.kind).sort()).toEqual([
          'processed',
          'rejected',
        ]);
        expect(
          results.find((result) => result.kind === 'rejected')?.transaction
            .failureCode,
        ).toBe(WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED);
        const persisted = await context.readWalletAndCounts();
        expect(persisted.wallet?.balance.toJSON().amount).toBe('100.00');
        expect(persisted.wallet?.version).toBe(3);
        expect(persisted.ledgerCount).toBe(2);
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.outboxCount).toBe(7);
      } finally {
        await context.cleanup();
      }
    });

    it('serializes a pending refund with a normal BET on the same wallet', async () => {
      const context = await createContext(orm);
      const other = createUseCaseContext(orm);
      const barrier = new TwoPartyBarrier();
      try {
        const refund = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'large-bet',
            money: { amount: '50.00', currency: 'BRL' },
          }),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'large-bet',
            money: { amount: '50.00', currency: 'BRL' },
          }),
        );
        const [resumed, normal] = await Promise.all([
          synchronizedWalletUseCase(context, barrier).resumePendingReference(
            refund.transactionId,
          ),
          synchronizedWalletUseCase(other, barrier).execute(
            makeInput(context.walletId, context.playerId, {
              money: { amount: '80.00', currency: 'BRL' },
            }),
          ),
        ]);
        expect(resumed.kind).toBe('processed');
        const persisted = await context.readWalletAndCounts();
        if (normal.status === WagerTransactionStatus.PROCESSED) {
          expect(persisted.wallet?.balance.toJSON().amount).toBe('20.00');
          expect(persisted.wallet?.version).toBe(4);
          expect(persisted.ledgerCount).toBe(3);
        } else {
          expect(normal.failureCode).toBe(
            WagerTransactionFailureCode.INSUFFICIENT_FUNDS,
          );
          expect(persisted.wallet?.balance.toJSON().amount).toBe('100.00');
          expect(persisted.wallet?.version).toBe(3);
          expect(persisted.ledgerCount).toBe(2);
        }
        const fresh = orm.em.fork({ clear: true });
        const entries = await fresh.find(WalletLedgerEntryEntity, {
          walletId: context.walletId,
        });
        const balanceFromEntries = entries.reduce(
          (sum, entry) =>
            sum +
            (entry.direction === 'CREDIT' ? 1 : -1) *
              Math.round(Number(entry.amount) * 100),
          10000,
        );
        expect(balanceFromEntries).toBe(
          Math.round(Number(persisted.wallet?.balance.toJSON().amount) * 100),
        );
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back every flushed financial and outbox write on resume failures', async () => {
      for (const stage of [
        'wallet',
        'transaction',
        'ledger',
        'first-event',
        'second-event',
      ] as const) {
        const context = await createContext(orm);
        try {
          const pending = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: WagerTransactionKind.REFUND,
              referenceExternalTransactionId: 'late-bet',
            }),
          );
          await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'late-bet',
            }),
          );
          const before = await context.readWalletAndCounts();
          expect(
            (
              await captureRejection(
                failingResumeUseCase(context, stage).resumePendingReference(
                  pending.transactionId,
                ),
              )
            ).message,
          ).toBe(`failure at ${stage}`);
          const after = await context.readWalletAndCounts();
          expect(after.wallet?.balance.toJSON()).toEqual(
            before.wallet?.balance.toJSON(),
          );
          expect(after.wallet?.version).toBe(before.wallet?.version);
          expect(after.transactionCount).toBe(before.transactionCount);
          expect(after.ledgerCount).toBe(before.ledgerCount);
          expect(after.outboxCount).toBe(before.outboxCount);
          const row = await orm.em
            .fork({ clear: true })
            .findOneOrFail(WagerTransactionEntity, {
              id: pending.transactionId,
            });
          expect(row.status).toBe('PENDING_REFERENCE');
          expect(row.resultBalanceAmount).toBe('100.00');
          expect(row.referenceTransactionId).toBeNull();
          expect(
            (
              await context.useCase.resumePendingReference(
                pending.transactionId,
              )
            ).kind,
          ).toBe('processed');
        } finally {
          await context.cleanup();
        }
      }
    });

    it('rolls back Inbox, pending transaction, context, job and Outbox in one outer transaction', async () => {
      const context = await createContext(orm);
      const messageId = randomUUID();
      const correlationId = randomUUID();
      try {
        expect(
          (
            await captureRejection(
              context.transactionManager.runInTransaction(async () => {
                const inbox = new MikroOrmInboxRepository(context.em);
                const claim = await inbox.claimProcessing(
                  'pending-test',
                  messageId,
                  'a'.repeat(64),
                  {},
                  randomUUID(),
                  10000,
                );
                expect(claim.kind).toBe('claimed');
                await context.useCase.execute(
                  makeInput(context.walletId, context.playerId, {
                    kind: WagerTransactionKind.REFUND,
                    referenceExternalTransactionId: 'missing',
                  }),
                  createEventContext({ correlationId }),
                );
                await context.transactionManager.flush();
                throw new Error('forced outer rollback');
              }),
            )
          ).message,
        ).toBe('forced outer rollback');
        const fresh = orm.em.fork({ clear: true });
        const rows = (await fresh.getConnection().execute(
          `SELECT
            (SELECT count(*)::int FROM inbox_messages WHERE consumer_name = ? AND message_id = ?) AS inbox_count,
            (SELECT count(*)::int FROM wager_pending_reference_contexts WHERE correlation_id = ?) AS context_count,
            (SELECT count(*)::int FROM wager_pending_reference_jobs j JOIN wager_transactions t ON t.id = j.transaction_id WHERE t.wallet_id = ?) AS job_count,
            (SELECT count(*)::int FROM outbox_messages WHERE correlation_id = ?) AS outbox_count,
            (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS transaction_count`,
          [
            'pending-test',
            messageId,
            correlationId,
            context.walletId,
            correlationId,
            context.walletId,
          ],
        )) as Array<{
          inbox_count: number;
          context_count: number;
          job_count: number;
          outbox_count: number;
          transaction_count: number;
        }>;
        expect(rows[0]).toEqual({
          inbox_count: 0,
          context_count: 0,
          job_count: 0,
          outbox_count: 0,
          transaction_count: 0,
        });
      } finally {
        await context.cleanup();
      }
    });

    it('serializes competing bets on one wallet across database transactions', async () => {
      const context = await createFundedContext(orm);
      const competingContext = createUseCaseContext(orm);
      const barrier = new TwoPartyBarrier();

      try {
        const inputs = [
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'concurrent-bet-a',
            idempotencyKey: 'concurrent-key-a',
            money: { amount: '80.00', currency: 'BRL' },
          }),
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'concurrent-bet-b',
            idempotencyKey: 'concurrent-key-b',
            money: { amount: '80.00', currency: 'BRL' },
          }),
        ];
        const [first, second] = await Promise.all([
          synchronizedWalletUseCase(competingContext, barrier).execute(
            inputs[0],
          ),
          synchronizedWalletUseCase(context, barrier).execute(inputs[1]),
        ]);
        const persisted = await context.readWalletAndCounts();
        const statuses = [first.status, second.status].sort((a, b) =>
          a.localeCompare(b),
        );

        expect(statuses).toEqual([
          WagerTransactionStatus.PROCESSED,
          WagerTransactionStatus.REJECTED,
        ]);
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '20.00',
          currency: 'BRL',
        });
        expect(persisted.wallet?.version).toBe(2);
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(2);
        const rejectedIndex =
          first.status === WagerTransactionStatus.REJECTED ? 0 : 1;
        const rejected = rejectedIndex === 0 ? first : second;
        expect(rejected.failureCode).toBe(
          WagerTransactionFailureCode.INSUFFICIENT_FUNDS,
        );
        const replay = await context.useCase.execute(inputs[rejectedIndex]);
        expect(replay).toMatchObject({
          transactionId: rejected.transactionId,
          status: WagerTransactionStatus.REJECTED,
          failureCode: WagerTransactionFailureCode.INSUFFICIENT_FUNDS,
          idempotentReplay: true,
        });
        expect(replay.balance.toJSON()).toEqual(rejected.balance.toJSON());
        const changedInput = {
          ...inputs[rejectedIndex],
          money: { amount: '79.00', currency: 'BRL' },
        };
        expect(
          await captureRejection(context.useCase.execute(changedInput)),
        ).toBeInstanceOf(IdempotencyConflictError);
        await expectLedgerBalance(orm, context.walletId, '20.00', 1);
      } finally {
        await context.cleanup();
      }
    });

    it('handles 50 simultaneous identical bets with one debit and 49 replays', async () => {
      const context = await createFundedContext(orm);
      const instances = Array.from({ length: 50 }, () =>
        createUseCaseContext(orm),
      );
      const barrier = new MultiPartyBarrier(3);
      const databasePids = new Set<number>();
      const input = makeInput(context.walletId, context.playerId, {
        externalTransactionId: randomUUID(),
        idempotencyKey: randomUUID(),
        money: { amount: '25.00', currency: 'BRL' },
      });
      try {
        const results = await Promise.all(
          instances.map((instance, index) => {
            const useCase =
              index < 3
                ? observedWalletUseCase(instance, barrier, databasePids)
                : instance.useCase;
            return useCase.execute(input);
          }),
        );
        expect(databasePids.size).toBe(3);
        expect(
          results.filter((result) => !result.idempotentReplay),
        ).toHaveLength(1);
        expect(
          results.filter((result) => result.idempotentReplay),
        ).toHaveLength(49);
        expect(
          new Set(results.map((result) => result.transactionId)).size,
        ).toBe(1);
        expect(
          results.every(
            (result) => result.status === WagerTransactionStatus.PROCESSED,
          ),
        ).toBe(true);
        expect(
          results.every((result) => result.balance.toJSON().amount === '75.00'),
        ).toBe(true);
        const persisted = await context.readWalletAndCounts();
        expect(persisted.transactionCount).toBe(2);
        expect(persisted.ledgerCount).toBe(2);
        await expectLedgerBalance(orm, context.walletId, '75.00', 1);
      } finally {
        await context.cleanup();
      }
    }, 30000);

    it('processes different wallets in three independent processes without a global lock', async () => {
      const contexts: Awaited<ReturnType<typeof createFundedContext>>[] = [];
      const children: AcceptanceChildProcess[] = [];
      try {
        for (let index = 0; index < 3; index += 1) {
          contexts.push(await createFundedContext(orm));
        }
        for (const context of contexts) {
          children.push(
            new AcceptanceChildProcess('financial-instance-child.ts', [
              context.walletId,
              context.playerId,
              randomUUID(),
            ]),
          );
        }
        const locked = await Promise.all(
          children.map((child) => child.waitFor('FINANCIAL_LOCKED')),
        );
        const pids = locked.map((value) => {
          if (
            typeof value !== 'object' ||
            value === null ||
            !('pid' in value) ||
            typeof value.pid !== 'number' ||
            !('databasePid' in value) ||
            typeof value.databasePid !== 'number'
          ) {
            throw new Error('Invalid financial process response');
          }
          return value;
        });
        expect(new Set(pids.map((value) => value.pid)).size).toBe(3);
        expect(new Set(pids.map((value) => value.databasePid)).size).toBe(3);
        const completed = children.map((child) =>
          child.waitFor('FINANCIAL_COMPLETED'),
        );
        children.forEach((child) => child.release());
        expect(await Promise.all(completed)).toEqual(
          contexts.map(() => ({
            status: 'PROCESSED',
            balance: { amount: '75.00', currency: 'BRL' },
          })),
        );
        for (const context of contexts) {
          await expectLedgerBalance(orm, context.walletId, '75.00', 1);
        }
      } finally {
        await Promise.all(children.map((child) => child.kill()));
        for (const context of contexts) await context.cleanup();
      }
    }, 45000);

    it('persists positive wallet opening and both events atomically', async () => {
      const context = createUseCaseContext(orm);
      const playerId = randomUUID();
      let walletId: string | undefined;

      try {
        const wallet = await context.openWalletUseCase.execute(
          {
            playerId,
            initialBalance: { amount: '35.00', currency: 'BRL' },
          },
          createEventContext({ correlationId: randomUUID() }),
        );
        walletId = wallet.id;
        const persisted = await context.transactionManager.runInTransaction(
          async () => {
            const transactionIds = await context.em.find(
              WagerTransactionEntity,
              { walletId: wallet.id },
            );
            const aggregateIds = [
              wallet.id,
              ...transactionIds.map((transaction) => transaction.id),
            ];

            return {
              wallet: await context.walletRepository.findById(wallet.id),
              transactionCount: transactionIds.length,
              ledgerCount: await context.em.count(WalletLedgerEntryEntity, {
                walletId: wallet.id,
              }),
              outbox: await context.em.find(OutboxMessageEntity, {
                aggregateId: { $in: aggregateIds },
              }),
            };
          },
        );

        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '35.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(1);
        expect(persisted.ledgerCount).toBe(1);
        const openingKeys = await context.em.getConnection().execute(
          `SELECT k.provider_id, k.idempotency_key, k.transaction_id
           FROM wager_idempotency_keys k JOIN wager_transactions t ON t.id = k.transaction_id
           WHERE t.wallet_id = ? AND t.kind = 'OPENING'`,
          [wallet.id],
        );
        expect(openingKeys).toEqual([
          {
            provider_id: 'internal',
            idempotency_key: `opening:${wallet.id}`,
            transaction_id: expect.any(String),
          },
        ]);
        expect(
          persisted.outbox.map((message) => message.eventType).sort(),
        ).toEqual(['WagerTransactionProcessed', 'WalletBalanceChanged']);
        expect(
          persisted.outbox.find(
            (message) => message.eventType === 'WalletBalanceChanged',
          )?.payload,
        ).toMatchObject({
          eventType: 'WalletBalanceChanged',
          data: {
            direction: 'CREDIT',
            balanceBefore: { amount: '0.00', currency: 'BRL' },
            balanceAfter: { amount: '35.00', currency: 'BRL' },
          },
        });
      } finally {
        if (walletId) {
          await context.cleanupWallet(walletId);
        }
      }
    });

    it('reconstructs the exact ledger balance after BET, WIN, LOSS, REFUND and ROLLBACK', async () => {
      const context = await createFundedContext(orm);
      const prefix = randomUUID();
      const operations = [
        {
          kind: WagerTransactionKind.BET,
          id: `${prefix}-bet-a`,
          amount: '10.00',
          before: '100.00',
          after: '90.00',
          direction: 'DEBIT',
          debits: 1,
        },
        {
          kind: WagerTransactionKind.WIN,
          id: `${prefix}-win`,
          amount: '20.00',
          before: '90.00',
          after: '110.00',
          direction: 'CREDIT',
          debits: 1,
        },
        {
          kind: WagerTransactionKind.LOSS,
          id: `${prefix}-loss`,
          amount: '10.00',
          before: '110.00',
          after: '110.00',
          direction: undefined,
          debits: 1,
        },
        {
          kind: WagerTransactionKind.REFUND,
          id: `${prefix}-refund`,
          amount: '10.00',
          before: '110.00',
          after: '120.00',
          direction: 'CREDIT',
          reference: `${prefix}-bet-a`,
          debits: 1,
        },
        {
          kind: WagerTransactionKind.BET,
          id: `${prefix}-bet-b`,
          amount: '5.00',
          before: '120.00',
          after: '115.00',
          direction: 'DEBIT',
          debits: 2,
        },
        {
          kind: WagerTransactionKind.ROLLBACK,
          id: `${prefix}-rollback`,
          amount: '5.00',
          before: '115.00',
          after: '120.00',
          direction: 'CREDIT',
          reference: `${prefix}-bet-b`,
          debits: 2,
        },
      ];
      try {
        for (const operation of operations) {
          const result = await context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              kind: operation.kind,
              externalTransactionId: operation.id,
              money: { amount: operation.amount, currency: 'BRL' },
              referenceExternalTransactionId: operation.reference,
            }),
          );
          expect(result.status).toBe(WagerTransactionStatus.PROCESSED);
          expect(result.balance.toJSON()).toEqual({
            amount: operation.after,
            currency: 'BRL',
          });
          const entries = (await orm.em
            .fork()
            .getConnection()
            .execute(
              `SELECT direction, amount::text, balance_before::text, balance_after::text
             FROM wallet_ledger_entries WHERE transaction_id = ?`,
              [result.transactionId],
            )) as Array<{
            direction: string;
            amount: string;
            balance_before: string;
            balance_after: string;
          }>;
          expect(entries).toEqual(
            operation.direction
              ? [
                  {
                    direction: operation.direction,
                    amount: operation.amount,
                    balance_before: operation.before,
                    balance_after: operation.after,
                  },
                ]
              : [],
          );
          await expectLedgerBalance(
            orm,
            context.walletId,
            operation.after,
            operation.debits,
          );
        }
      } finally {
        await context.cleanup();
      }
    });

    it('does not create transaction, ledger or outbox rows for zero-balance opening', async () => {
      const context = createUseCaseContext(orm);
      let walletId: string | undefined;

      try {
        const wallet = await context.openWalletUseCase.execute(
          {
            playerId: randomUUID(),
            initialBalance: { amount: '0.00', currency: 'BRL' },
          },
          createEventContext({ correlationId: randomUUID() }),
        );
        walletId = wallet.id;
        const counts = await context.transactionManager.runInTransaction(
          async () => ({
            transactionCount: await context.em.count(WagerTransactionEntity, {
              walletId: wallet.id,
            }),
            ledgerCount: await context.em.count(WalletLedgerEntryEntity, {
              walletId: wallet.id,
            }),
            outboxCount: await context.countOutboxForWallet(wallet.id),
          }),
        );

        expect(counts).toEqual({
          transactionCount: 0,
          ledgerCount: 0,
          outboxCount: 0,
        });
      } finally {
        if (walletId) {
          await context.cleanupWallet(walletId);
        }
      }
    });

    it('commits only one balance movement for concurrent identical requests', async () => {
      const context = await createContext(orm);
      const competingContext = createUseCaseContext(orm);
      const synchronization = createLookupSynchronization(1);
      const firstExecution = createSynchronizedUseCase(
        context,
        synchronization,
      );
      const secondExecution = createSynchronizedUseCase(
        competingContext,
        synchronization,
      );

      try {
        const input = makeInput(context.walletId, context.playerId, {
          externalTransactionId: 'concurrent-idempotent-bet',
          idempotencyKey: 'concurrent-idempotency-key',
          money: { amount: '25.00', currency: 'BRL' },
        });
        const eventContext = createEventContext({
          correlationId: randomUUID(),
          causationId: 'integration-command',
        });
        const [first, second] = await Promise.all([
          firstExecution.useCase.execute(input, eventContext),
          secondExecution.useCase.execute(input, eventContext),
        ]);
        const persisted = await context.readWalletAndCounts();

        expect(first.transactionId).toBe(second.transactionId);
        expect(
          [first.idempotentReplay, second.idempotentReplay].sort(
            (a, b) => Number(a) - Number(b),
          ),
        ).toEqual([false, true]);
        expect(first.balance.toJSON()).toEqual({
          amount: '75.00',
          currency: 'BRL',
        });
        expect(second.balance.toJSON()).toEqual(first.balance.toJSON());
        expect(persisted.wallet?.balance.toJSON()).toEqual(
          first.balance.toJSON(),
        );
        expect(persisted.transactionCount).toBe(1);
        expect(persisted.ledgerCount).toBe(1);
        expect(persisted.outboxCount).toBe(2);
        expect(context.em).not.toBe(competingContext.em);
        expectLookupMisses([firstExecution, secondExecution], 1);
        expect(
          [
            firstExecution.observations.transactionManagerRuns,
            secondExecution.observations.transactionManagerRuns,
          ].sort((a, b) => a - b),
        ).toEqual([1, 1]);
        expect(
          [
            firstExecution.observations.uniqueFlushFailures,
            secondExecution.observations.uniqueFlushFailures,
          ].reduce((total, count) => total + count, 0),
        ).toBe(0);
      } finally {
        await context.cleanup();
      }
    });

    it('recovers an idempotency unique conflict after the failed transaction rolls back', async () => {
      const firstContext = await createContext(orm);
      const secondContext = await createContext(orm);

      try {
        const [first, second] = await Promise.allSettled([
          firstContext.useCase.execute(
            makeInput(firstContext.walletId, firstContext.playerId, {
              externalTransactionId: 'same-key-first',
              idempotencyKey: 'same-idempotency-key',
            }),
          ),
          secondContext.useCase.execute(
            makeInput(secondContext.walletId, secondContext.playerId, {
              externalTransactionId: 'same-key-second',
              idempotencyKey: 'same-idempotency-key',
            }),
          ),
        ]);
        const fulfilled = [first, second].filter(
          (result) => result.status === 'fulfilled',
        );
        const rejected = [first, second].find(
          (result): result is PromiseRejectedResult =>
            result.status === 'rejected',
        );

        expect(fulfilled).toHaveLength(1);
        expect(rejected).toBeDefined();
        expect(rejected?.reason).toBeInstanceOf(IdempotencyConflictError);
      } finally {
        await firstContext.cleanup();
        await secondContext.cleanup();
      }
    });

    it('recovers concurrent idempotency conflicts for LOSS before persisting events', async () => {
      await expectConcurrentIdempotencyConflict(orm, {
        kind: WagerTransactionKind.LOSS,
        expectedStatus: WagerTransactionStatus.PROCESSED,
        expectedEventType: 'WagerTransactionProcessed',
        suffix: 'loss',
      });
    });

    it('recovers concurrent idempotency conflicts for pending references before persisting events', async () => {
      await expectConcurrentIdempotencyConflict(orm, {
        kind: WagerTransactionKind.REFUND,
        expectedStatus: WagerTransactionStatus.PENDING_REFERENCE,
        expectedEventType: 'WagerTransactionPendingReference',
        suffix: 'pending',
        referenceExternalTransactionId: 'not-yet-arrived',
      });
    });

    it('recovers concurrent idempotency conflicts for rejections before persisting events', async () => {
      await expectConcurrentIdempotencyConflict(orm, {
        kind: WagerTransactionKind.BET,
        expectedStatus: WagerTransactionStatus.REJECTED,
        expectedEventType: 'WagerTransactionRejected',
        suffix: 'rejected',
        money: { amount: '150.00', currency: 'BRL' },
      });
    });

    it('rejects a ROLLBACK of a BET after its REFUND has processed', async () => {
      const context = await createContext(orm);

      try {
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'refund-then-rollback-bet',
          }),
        );
        const refund = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'refund-then-rollback-refund',
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'refund-then-rollback-bet',
          }),
        );
        const rollback = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'refund-then-rollback-rollback',
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: 'refund-then-rollback-bet',
          }),
        );
        const persisted = await context.readWalletAndCounts();

        expect(refund.status).toBe(WagerTransactionStatus.PROCESSED);
        expect(rollback.status).toBe(WagerTransactionStatus.REJECTED);
        expect(rollback.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
        );
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('rejects a REFUND of a BET after its ROLLBACK has processed', async () => {
      const context = await createContext(orm);

      try {
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-then-refund-bet',
          }),
        );
        const rollback = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-then-refund-rollback',
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: 'rollback-then-refund-bet',
          }),
        );
        const refund = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-then-refund-refund',
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'rollback-then-refund-bet',
          }),
        );
        const persisted = await context.readWalletAndCounts();

        expect(rollback.status).toBe(WagerTransactionStatus.PROCESSED);
        expect(refund.status).toBe(WagerTransactionStatus.REJECTED);
        expect(refund.failureCode).toBe(
          WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
        );
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('allows a ROLLBACK that references a processed REFUND', async () => {
      const context = await createContext(orm);

      try {
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-refund-bet',
          }),
        );
        const refund = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-refund-refund',
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'rollback-refund-bet',
          }),
        );
        const rollback = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'rollback-refund-rollback',
            kind: WagerTransactionKind.ROLLBACK,
            referenceExternalTransactionId: 'rollback-refund-refund',
          }),
        );
        const persisted = await context.readWalletAndCounts();

        expect(refund.status).toBe(WagerTransactionStatus.PROCESSED);
        expect(rollback.status).toBe(WagerTransactionStatus.PROCESSED);
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '90.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(3);
      } finally {
        await context.cleanup();
      }
    });

    it('serializes concurrent REFUND and ROLLBACK operations for one BET', async () => {
      const context = await createContext(orm);
      const competingContext = createUseCaseContext(orm);

      try {
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'concurrent-reversal-bet',
          }),
        );
        const [refund, rollback] = await Promise.all([
          context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'concurrent-reversal-refund',
              kind: WagerTransactionKind.REFUND,
              referenceExternalTransactionId: 'concurrent-reversal-bet',
            }),
          ),
          competingContext.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'concurrent-reversal-rollback',
              kind: WagerTransactionKind.ROLLBACK,
              referenceExternalTransactionId: 'concurrent-reversal-bet',
            }),
          ),
        ]);
        const persisted = await context.readWalletAndCounts();
        const statuses = [refund.status, rollback.status].sort((a, b) =>
          a.localeCompare(b),
        );

        expect(statuses).toEqual([
          WagerTransactionStatus.PROCESSED,
          WagerTransactionStatus.REJECTED,
        ]);
        expect(
          [refund.failureCode, rollback.failureCode].filter(Boolean),
        ).toEqual([WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED]);
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(3);
        expect(persisted.ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('enforces cross-type reversal exclusivity with the PostgreSQL index', async () => {
      const context = await createContext(orm);

      try {
        const bet = await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'indexed-reversal-bet',
          }),
        );
        await context.useCase.execute(
          makeInput(context.walletId, context.playerId, {
            externalTransactionId: 'indexed-reversal-refund',
            kind: WagerTransactionKind.REFUND,
            referenceExternalTransactionId: 'indexed-reversal-bet',
          }),
        );

        const error = await captureRejection(
          context.transactionManager.runInTransaction(async () => {
            const duplicateReversal = context.em.create(
              WagerTransactionEntity,
              {
                id: randomUUID(),
                providerId: 'integration-provider',
                externalTransactionId: 'indexed-reversal-duplicate',
                idempotencyKey: randomUUID(),
                payloadHash: '0'.repeat(64),
                walletId: context.walletId,
                playerId: context.playerId,
                roundId: 'integration-round',
                gameId: 'integration-game',
                kind: WagerTransactionKind.ROLLBACK,
                status: WagerTransactionStatus.PROCESSED,
                amount: '10.00',
                currency: 'BRL',
                referenceTransactionId: bet.transactionId,
                resultBalanceAmount: '100.00',
                resultBalanceCurrency: 'BRL',
                createdAt: new Date(),
                processedAt: new Date(),
              },
            );
            context.em.persist(duplicateReversal);
            await context.transactionManager.flush();
          }),
        );
        const persisted = await context.readWalletAndCounts();

        expect(error.message).toContain('uq_wager_single_processed_reversal');
        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.transactionCount).toBe(2);
        expect(persisted.ledgerCount).toBe(2);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back the wallet and flushed transaction when ledger persistence fails', async () => {
      const context = await createContext(orm);
      const failingLedgerRepository: WalletLedgerRepository = {
        findByWalletId: (walletId) =>
          context.ledgerRepository.findByWalletId(walletId),
        async save() {
          throw new Error('Simulated ledger persistence failure');
        },
      };
      const failingUseCase = new ProcessWagerTransactionUseCase(
        context.walletRepository,
        failingLedgerRepository,
        context.transactionRepository,
        context.outboxRepository,
        context.transactionManager,
      );

      try {
        const error = await captureRejection(
          failingUseCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'rollback-bet',
              idempotencyKey: 'rollback-key',
              money: { amount: '25.00', currency: 'BRL' },
            }),
          ),
        );
        expect(error.message).toBe('Simulated ledger persistence failure');

        const persisted = await context.readWalletAndCounts();

        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.wallet?.version).toBe(1);
        expect(persisted.transactionCount).toBe(0);
        expect(persisted.ledgerCount).toBe(0);
        expect(persisted.outboxCount).toBe(0);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back wallet, transaction and ledger when outbox persistence fails', async () => {
      const context = await createContext(orm);
      const failingOutboxRepository: OutboxRepository = {
        findByEventId: (eventId) =>
          context.outboxRepository.findByEventId(eventId),
        findDueUnpublished: (at, limit) =>
          context.outboxRepository.findDueUnpublished(at, limit),
        claimDue: (limit, leaseDurationMs) =>
          context.outboxRepository.claimDue(limit, leaseDurationMs),
        markPublished: (id, leaseToken, at) =>
          context.outboxRepository.markPublished(id, leaseToken, at),
        scheduleRetry: (id, leaseToken, at, error, maxBackoffMs) =>
          context.outboxRepository.scheduleRetry(
            id,
            leaseToken,
            at,
            error,
            maxBackoffMs,
          ),
        async save(message) {
          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
          throw new Error('Simulated outbox persistence failure');
        },
      };
      const failingUseCase = new ProcessWagerTransactionUseCase(
        context.walletRepository,
        context.ledgerRepository,
        context.transactionRepository,
        failingOutboxRepository,
        context.transactionManager,
      );

      try {
        const error = await captureRejection(
          failingUseCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'outbox-rollback-bet',
              idempotencyKey: 'outbox-rollback-key',
            }),
          ),
        );
        expect(error.message).toBe('Simulated outbox persistence failure');

        const persisted = await context.readWalletAndCounts();

        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.wallet?.version).toBe(1);
        expect(persisted.transactionCount).toBe(0);
        expect(persisted.ledgerCount).toBe(0);
        expect(persisted.outboxCount).toBe(0);
      } finally {
        await context.cleanup();
      }
    });

    it('rolls back all records when persisting the second event fails', async () => {
      const context = await createContext(orm);
      let saveAttempts = 0;
      let firstPersistedEventId: string | undefined;
      const failingOutboxRepository: OutboxRepository = {
        findByEventId: (eventId) =>
          context.outboxRepository.findByEventId(eventId),
        findDueUnpublished: (at, limit) =>
          context.outboxRepository.findDueUnpublished(at, limit),
        claimDue: (limit, leaseDurationMs) =>
          context.outboxRepository.claimDue(limit, leaseDurationMs),
        markPublished: (id, leaseToken, at) =>
          context.outboxRepository.markPublished(id, leaseToken, at),
        scheduleRetry: (id, leaseToken, at, error, maxBackoffMs) =>
          context.outboxRepository.scheduleRetry(
            id,
            leaseToken,
            at,
            error,
            maxBackoffMs,
          ),
        async save(message) {
          saveAttempts += 1;
          if (saveAttempts === 2) {
            throw new Error('Simulated second outbox persistence failure');
          }

          await context.outboxRepository.save(message);
          await context.transactionManager.flush();
          if (saveAttempts === 1) {
            firstPersistedEventId = message.eventId;
          }
        },
      };
      const failingUseCase = new ProcessWagerTransactionUseCase(
        context.walletRepository,
        context.ledgerRepository,
        context.transactionRepository,
        failingOutboxRepository,
        context.transactionManager,
      );

      try {
        const error = await captureRejection(
          failingUseCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'second-event-rollback-bet',
              idempotencyKey: 'second-event-rollback-key',
            }),
          ),
        );
        expect(error.message).toBe(
          'Simulated second outbox persistence failure',
        );
        expect(saveAttempts).toBe(2);
        if (firstPersistedEventId === undefined) {
          throw new Error('The first Outbox event was not flushed');
        }

        const persisted = await context.readWalletAndCounts();
        const outboxRows = await context.em
          .getConnection()
          .execute('SELECT event_id FROM outbox_messages WHERE event_id = ?', [
            firstPersistedEventId,
          ]);

        expect(persisted.wallet?.balance.toJSON()).toEqual({
          amount: '100.00',
          currency: 'BRL',
        });
        expect(persisted.wallet?.version).toBe(1);
        expect(persisted.transactionCount).toBe(0);
        expect(persisted.ledgerCount).toBe(0);
        expect(persisted.outboxCount).toBe(0);
        expect(outboxRows).toHaveLength(0);
      } finally {
        await context.cleanup();
      }
    });
  },
);

async function expectConcurrentIdempotencyConflict(
  orm: MikroORM,
  options: {
    kind: WagerTransactionKind;
    expectedStatus: WagerTransactionStatus;
    expectedEventType: string;
    suffix: string;
    money?: { amount: string; currency: string };
    referenceExternalTransactionId?: string;
  },
): Promise<void> {
  const firstContext = await createContext(orm);
  const secondContext = await createContext(orm);
  const synchronization = createLookupSynchronization(2);
  const firstExecution = createSynchronizedUseCase(
    firstContext,
    synchronization,
  );
  const secondExecution = createSynchronizedUseCase(
    secondContext,
    synchronization,
  );

  try {
    expect(firstContext.em).not.toBe(secondContext.em);
    const [first, second] = await Promise.allSettled([
      firstExecution.useCase.execute(
        makeInput(firstContext.walletId, firstContext.playerId, {
          externalTransactionId: `same-key-${options.suffix}-first`,
          idempotencyKey: `same-key-${options.suffix}`,
          kind: options.kind,
          money: options.money,
          referenceExternalTransactionId:
            options.referenceExternalTransactionId,
        }),
      ),
      secondExecution.useCase.execute(
        makeInput(secondContext.walletId, secondContext.playerId, {
          externalTransactionId: `same-key-${options.suffix}-second`,
          idempotencyKey: `same-key-${options.suffix}`,
          kind: options.kind,
          money: options.money,
          referenceExternalTransactionId:
            options.referenceExternalTransactionId,
        }),
      ),
    ]);

    expectLookupMisses([firstExecution, secondExecution], 2);
    const fulfilled = [first, second].filter(
      (result) => result.status === 'fulfilled',
    );
    const rejected = [first, second].find(
      (result): result is PromiseRejectedResult => result.status === 'rejected',
    );
    const statuses = [first, second].flatMap((result) =>
      result.status === 'fulfilled' ? [result.value.status] : [],
    );
    const persisted = await Promise.all([
      firstContext.readWalletAndCounts(),
      secondContext.readWalletAndCounts(),
    ]);
    const eventTypes = await Promise.all(
      [firstContext, secondContext].map((context) =>
        context.transactionManager.runInTransaction(async () => {
          const transactions = await context.em.find(WagerTransactionEntity, {
            walletId: context.walletId,
          });
          const aggregateIds = [
            context.walletId,
            ...transactions.map((transaction) => transaction.id),
          ];
          const messages = await context.em.find(OutboxMessageEntity, {
            aggregateId: { $in: aggregateIds },
          });

          return messages.map((message) => message.eventType);
        }),
      ),
    );

    expect(fulfilled).toHaveLength(1);
    expect(rejected?.reason).toBeInstanceOf(IdempotencyConflictError);
    expect(statuses).toEqual([options.expectedStatus]);
    expect(
      persisted.reduce((count, result) => count + result.transactionCount, 0),
    ).toBe(1);
    expect(
      persisted.reduce((count, result) => count + result.ledgerCount, 0),
    ).toBe(0);
    expect(
      persisted.reduce((count, result) => count + result.outboxCount, 0),
    ).toBe(1);
    expect(eventTypes.flat()).toEqual([options.expectedEventType]);
    expect(
      persisted.every(
        (result) =>
          result.wallet?.balance.toJSON().amount === '100.00' &&
          result.wallet?.version === 1,
      ),
    ).toBe(true);

    const executions = [firstExecution, secondExecution];
    const uniqueFailureIndex = executions.findIndex(
      (execution) => execution.observations.uniqueFlushFailures === 1,
    );
    expect(uniqueFailureIndex).toBeGreaterThanOrEqual(0);
    if (uniqueFailureIndex < 0) {
      throw new Error('No operation observed the unique constraint violation');
    }

    const uniqueFailureResult = uniqueFailureIndex === 0 ? first : second;
    expect(uniqueFailureResult.status).toBe('rejected');
    if (uniqueFailureResult.status !== 'rejected') {
      throw new Error('The operation with a unique violation must be rejected');
    }
    expect(uniqueFailureResult.reason).toBeInstanceOf(IdempotencyConflictError);
    const uniqueFailureExecution = executions[uniqueFailureIndex];
    if (!uniqueFailureExecution) {
      throw new Error('Unique-violation execution was not recorded');
    }
    expect(uniqueFailureExecution.observations.transactionManagerRuns).toBe(2);
    expect(
      executions.reduce(
        (total, execution) =>
          total + execution.observations.uniqueFlushFailures,
        0,
      ),
    ).toBe(1);
    expect(
      executions
        .map((execution) => execution.observations.transactionManagerRuns)
        .sort((a, b) => a - b),
    ).toEqual([1, 2]);
  } finally {
    await firstContext.cleanup();
    await secondContext.cleanup();
  }
}

type LookupBarrierPair = readonly [TwoPartyBarrier, TwoPartyBarrier];

interface LookupSynchronization {
  readonly phases: 1 | 2;
  readonly idempotencyBarriers: LookupBarrierPair;
  readonly externalTransactionBarriers: LookupBarrierPair;
}

interface SynchronizedUseCase {
  readonly useCase: ProcessWagerTransactionUseCase;
  readonly synchronization: LookupSynchronization;
  readonly observations: {
    idempotencyAbsenceChecks: number;
    externalTransactionAbsenceChecks: number;
    uniqueFlushFailures: number;
    transactionManagerRuns: number;
  };
}

class TwoPartyBarrier {
  private arrivals = 0;
  private release!: () => void;
  private readonly released = new Promise<void>((resolve) => {
    this.release = resolve;
  });

  async arrive(): Promise<void> {
    this.arrivals += 1;
    if (this.arrivals === 2) {
      this.release();
    }

    await this.released;
  }

  get arrivalCount(): number {
    return this.arrivals;
  }
}

class MultiPartyBarrier {
  private arrivals = 0;
  private release!: () => void;
  private readonly released = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('Timed out waiting for concurrent transactions')),
      10000,
    );
    this.release = () => {
      clearTimeout(timer);
      resolve();
    };
  });

  constructor(private readonly parties: number) {}

  async arrive(): Promise<void> {
    this.arrivals += 1;
    if (this.arrivals === this.parties) this.release();
    await this.released;
  }
}

function createLookupSynchronization(phases: 1 | 2): LookupSynchronization {
  return {
    phases,
    idempotencyBarriers: [new TwoPartyBarrier(), new TwoPartyBarrier()],
    externalTransactionBarriers: [new TwoPartyBarrier(), new TwoPartyBarrier()],
  };
}

function createSynchronizedUseCase(
  context: ReturnType<typeof createUseCaseContext>,
  synchronization: LookupSynchronization,
): SynchronizedUseCase {
  const observations = {
    idempotencyAbsenceChecks: 0,
    externalTransactionAbsenceChecks: 0,
    uniqueFlushFailures: 0,
    transactionManagerRuns: 0,
  };
  let idempotencyLookup = 0;
  let externalTransactionLookup = 0;

  const transactionRepository: WagerTransactionRepository = {
    createPendingReferenceJob: (id) =>
      context.transactionRepository.createPendingReferenceJob(id),
    removePendingReferenceJob: (id) =>
      context.transactionRepository.removePendingReferenceJob(id),
    isPendingReferenceJobExpired: (id) =>
      context.transactionRepository.isPendingReferenceJobExpired(id),
    hasConsistentPendingReferenceEvent: (transaction, eventContext) =>
      context.transactionRepository.hasConsistentPendingReferenceEvent(
        transaction,
        eventContext,
      ),
    findById: (id) => context.transactionRepository.findById(id),
    findWalletIdById: (id) =>
      context.transactionRepository.findWalletIdById(id),
    findByIdForUpdate: (id) =>
      context.transactionRepository.findByIdForUpdate(id),
    savePendingReferenceContext: (id, eventContext) =>
      context.transactionRepository.savePendingReferenceContext(
        id,
        eventContext,
      ),
    findPendingReferenceContext: (id) =>
      context.transactionRepository.findPendingReferenceContext(id),
    async findByProviderIdAndExternalTransactionId(
      providerId,
      externalTransactionId,
    ) {
      const result =
        await context.transactionRepository.findByProviderIdAndExternalTransactionId(
          providerId,
          externalTransactionId,
        );
      const phase = ++externalTransactionLookup;

      if (phase <= synchronization.phases) {
        if (result !== null) {
          throw new Error(
            'Expected the synchronized external-transaction lookup to be absent',
          );
        }

        observations.externalTransactionAbsenceChecks += 1;
        await synchronization.externalTransactionBarriers[phase - 1].arrive();
      }

      return result;
    },
    async findByProviderIdAndIdempotencyKey(providerId, idempotencyKey) {
      const result =
        await context.transactionRepository.findByProviderIdAndIdempotencyKey(
          providerId,
          idempotencyKey,
        );
      const phase = ++idempotencyLookup;

      if (phase <= synchronization.phases) {
        if (result !== null) {
          throw new Error(
            'Expected the synchronized idempotency lookup to be absent',
          );
        }

        observations.idempotencyAbsenceChecks += 1;
        await synchronization.idempotencyBarriers[phase - 1].arrive();
      }

      return result;
    },
    reserveIdempotencyKey: (providerId, idempotencyKey, transactionId) =>
      context.transactionRepository.reserveIdempotencyKey(
        providerId,
        idempotencyKey,
        transactionId,
      ),
    hasProcessedReversal: (referenceTransactionId, kinds) =>
      context.transactionRepository.hasProcessedReversal(
        referenceTransactionId,
        kinds,
      ),
    save: (transaction) => context.transactionRepository.save(transaction),
  };

  const transactionManager: TransactionManager = {
    runInTransactionOrJoin: (operation) =>
      context.transactionManager.runInTransactionOrJoin(operation),
    async runInTransaction<T>(operation: () => Promise<T>): Promise<T> {
      observations.transactionManagerRuns += 1;
      return context.transactionManager.runInTransaction(operation);
    },
    async flush(): Promise<void> {
      try {
        await context.transactionManager.flush();
      } catch (error) {
        if (error instanceof UniqueConstraintViolationException) {
          observations.uniqueFlushFailures += 1;
        }

        throw error;
      }
    },
  };

  return {
    useCase: new ProcessWagerTransactionUseCase(
      context.walletRepository,
      context.ledgerRepository,
      transactionRepository,
      context.outboxRepository,
      transactionManager,
    ),
    synchronization,
    observations,
  };
}

function expectLookupMisses(
  executions: readonly SynchronizedUseCase[],
  phases: 1 | 2,
): void {
  const synchronization = executions[0].synchronization;

  for (const execution of executions) {
    expect(execution.observations.idempotencyAbsenceChecks).toBe(phases);
    expect(execution.observations.externalTransactionAbsenceChecks).toBe(
      phases,
    );
  }

  for (let phase = 0; phase < phases; phase += 1) {
    expect(synchronization.idempotencyBarriers[phase].arrivalCount).toBe(2);
    expect(
      synchronization.externalTransactionBarriers[phase].arrivalCount,
    ).toBe(2);
  }
}

async function createContext(orm: MikroORM) {
  const persistence = createUseCaseContext(orm);
  const walletId = randomUUID();
  const playerId = randomUUID();
  const wallet = Wallet.open({
    id: walletId,
    playerId,
    initialBalance: Money.from({ amount: '100.00', currency: 'BRL' }),
    at: new Date(),
    openingTransactionId: randomUUID(),
    openingEntryId: randomUUID(),
  }).wallet;

  await persistence.transactionManager.runInTransaction(() =>
    persistence.walletRepository.save(wallet),
  );

  return {
    walletId,
    playerId,
    ...persistence,
    async readWalletAndCounts() {
      return persistence.transactionManager.runInTransaction(async () => ({
        wallet: await persistence.walletRepository.findById(walletId),
        transactionCount: await persistence.em.count(WagerTransactionEntity, {
          walletId,
        }),
        ledgerCount: await persistence.em.count(WalletLedgerEntryEntity, {
          walletId,
        }),
        outboxCount: await persistence.countOutboxForWallet(walletId),
      }));
    },
    async cleanup() {
      await persistence.cleanupWallet(walletId);
    },
  };
}

async function createFundedContext(orm: MikroORM) {
  const persistence = createUseCaseContext(orm);
  const playerId = randomUUID();
  const wallet = await persistence.openWalletUseCase.execute({
    playerId,
    initialBalance: { amount: '100.00', currency: 'BRL' },
  });
  const walletId = wallet.id;
  return {
    walletId,
    playerId,
    ...persistence,
    async readWalletAndCounts() {
      return persistence.transactionManager.runInTransaction(async () => ({
        wallet: await persistence.walletRepository.findById(walletId),
        transactionCount: await persistence.em.count(WagerTransactionEntity, {
          walletId,
        }),
        ledgerCount: await persistence.em.count(WalletLedgerEntryEntity, {
          walletId,
        }),
      }));
    },
    async cleanup() {
      await persistence.cleanupWallet(walletId);
    },
  };
}

async function expectLedgerBalance(
  orm: MikroORM,
  walletId: string,
  expectedBalance: string,
  expectedDebits: number,
): Promise<void> {
  const rows = (await orm.em
    .fork()
    .getConnection()
    .execute(
      `SELECT w.balance::text AS balance,
            COALESCE(SUM(CASE l.direction WHEN 'CREDIT' THEN l.amount
              WHEN 'DEBIT' THEN -l.amount END), 0)::numeric(19,2)::text AS reconstructed,
            count(*) FILTER (WHERE l.direction = 'DEBIT')::int AS debits
     FROM wallets w LEFT JOIN wallet_ledger_entries l ON l.wallet_id = w.id
     WHERE w.id = ? GROUP BY w.id`,
      [walletId],
    )) as Array<{ balance: string; reconstructed: string; debits: number }>;
  expect(rows).toEqual([
    {
      balance: expectedBalance,
      reconstructed: expectedBalance,
      debits: expectedDebits,
    },
  ]);
}

function observedWalletUseCase(
  context: ReturnType<typeof createUseCaseContext>,
  barrier: MultiPartyBarrier,
  databasePids: Set<number>,
): ProcessWagerTransactionUseCase {
  const wallet = new Proxy(context.walletRepository, {
    get(target, property, receiver) {
      if (property === 'findByIdForUpdate') {
        return async (id: string) => {
          const tx = context.em.getTransactionContext();
          if (!tx) throw new Error('Expected an active database transaction');
          const rows = (await context.em
            .getConnection()
            .execute(
              'SELECT pg_backend_pid() AS pid',
              [],
              'all',
              tx,
            )) as Array<{ pid: number }>;
          databasePids.add(rows[0]!.pid);
          await barrier.arrive();
          return target.findByIdForUpdate(id);
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  return new ProcessWagerTransactionUseCase(
    wallet,
    context.ledgerRepository,
    context.transactionRepository,
    context.outboxRepository,
    context.transactionManager,
  );
}

function createUseCaseContext(orm: MikroORM) {
  const em = orm.em.fork({ useContext: true });
  const transactionManager = new MikroOrmTransactionManager(em);
  const walletRepository = new MikroOrmWalletRepository(em);
  const ledgerRepository = new MikroOrmWalletLedgerRepository(em);
  const transactionRepository = new MikroOrmWagerTransactionRepository(em);
  const outboxRepository = new MikroOrmOutboxRepository(em);
  const openWalletUseCase = new OpenWalletUseCase(
    walletRepository,
    ledgerRepository,
    transactionRepository,
    outboxRepository,
    transactionManager,
  );

  return {
    em,
    useCase: new ProcessWagerTransactionUseCase(
      walletRepository,
      ledgerRepository,
      transactionRepository,
      outboxRepository,
      transactionManager,
    ),
    openWalletUseCase,
    transactionManager,
    walletRepository,
    ledgerRepository,
    transactionRepository,
    outboxRepository,
    async countOutboxForWallet(walletId: string) {
      const transactions = await em.find(WagerTransactionEntity, { walletId });
      const aggregateIds = [
        walletId,
        ...transactions.map((transaction) => transaction.id),
      ];

      return em.count(OutboxMessageEntity, {
        aggregateId: { $in: aggregateIds },
      });
    },
    async cleanupWallet(walletId: string) {
      await transactionManager.runInTransaction(async () => {
        const transactions = await em.find(WagerTransactionEntity, {
          walletId,
        });
        const aggregateIds = [
          walletId,
          ...transactions.map((transaction) => transaction.id),
        ];
        await em.nativeDelete(OutboxMessageEntity, {
          aggregateId: { $in: aggregateIds },
        });
        await deleteTestLedgerEntries(em, walletId);
        await em.getConnection().execute(
          `DELETE FROM wager_idempotency_keys
           WHERE transaction_id IN (SELECT id FROM wager_transactions WHERE wallet_id = ?)`,
          [walletId],
          'run',
          em.getTransactionContext(),
        );
        await em.nativeDelete(WagerTransactionEntity, { walletId });
        await em.nativeDelete(WalletEntity, { id: walletId });
      });
    },
  };
}

function synchronizedWalletUseCase(
  context: ReturnType<typeof createUseCaseContext>,
  barrier: TwoPartyBarrier,
): ProcessWagerTransactionUseCase {
  const wallet = new Proxy(context.walletRepository, {
    get(target, property, receiver) {
      if (property === 'findByIdForUpdate') {
        return async (id: string) => {
          await barrier.arrive();
          return target.findByIdForUpdate(id);
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  return new ProcessWagerTransactionUseCase(
    wallet,
    context.ledgerRepository,
    context.transactionRepository,
    context.outboxRepository,
    context.transactionManager,
  );
}

function failingResumeUseCase(
  context: ReturnType<typeof createUseCaseContext>,
  stage: 'wallet' | 'transaction' | 'ledger' | 'first-event' | 'second-event',
): ProcessWagerTransactionUseCase {
  const failAfterFlush = async (point: string) => {
    await context.transactionManager.flush();
    throw new Error(`failure at ${point}`);
  };
  const wallet = new Proxy(context.walletRepository, {
    get(target, property, receiver) {
      if (property === 'save' && stage === 'wallet') {
        return async (value: Wallet) => {
          await target.save(value);
          await failAfterFlush(stage);
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  const transactions = new Proxy(context.transactionRepository, {
    get(target, property, receiver) {
      if (property === 'save' && stage === 'transaction') {
        return async (value: WagerTransaction) => {
          await target.save(value);
          await failAfterFlush(stage);
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  const ledger = new Proxy(context.ledgerRepository, {
    get(target, property, receiver) {
      if (property === 'save' && stage === 'ledger') {
        return async (value: WalletLedgerEntry) => {
          await target.save(value);
          await failAfterFlush(stage);
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  let eventCount = 0;
  const outbox = new Proxy(context.outboxRepository, {
    get(target, property, receiver) {
      if (
        property === 'save' &&
        (stage === 'first-event' || stage === 'second-event')
      ) {
        return async (value: OutboxMessage) => {
          await target.save(value);
          eventCount += 1;
          if (eventCount === (stage === 'first-event' ? 1 : 2)) {
            await failAfterFlush(stage);
          }
        };
      }
      return Reflect.get(target, property, receiver);
    },
  });
  return new ProcessWagerTransactionUseCase(
    wallet,
    ledger,
    transactions,
    outbox,
    context.transactionManager,
  );
}

function makeInput(
  walletId: string,
  playerId: string,
  overrides: Partial<{
    providerId: string;
    externalTransactionId: string;
    idempotencyKey: string;
    money: { amount: string; currency: string };
    kind: WagerTransactionKind;
    referenceExternalTransactionId: string;
  }> = {},
) {
  return {
    providerId: overrides.providerId ?? 'integration-provider',
    externalTransactionId: overrides.externalTransactionId ?? randomUUID(),
    idempotencyKey: overrides.idempotencyKey ?? randomUUID(),
    walletId,
    playerId,
    roundId: 'integration-round',
    gameId: 'integration-game',
    kind: overrides.kind ?? WagerTransactionKind.BET,
    money: overrides.money ?? { amount: '10.00', currency: 'BRL' },
    referenceExternalTransactionId: overrides.referenceExternalTransactionId,
  };
}

async function captureRejection(operation: Promise<unknown>): Promise<Error> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof Error) {
      return error;
    }

    throw error;
  }

  throw new Error('Expected the operation to reject');
}
