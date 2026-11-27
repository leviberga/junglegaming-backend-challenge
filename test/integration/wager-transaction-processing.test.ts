import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM } from '@mikro-orm/postgresql';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';

import { IdempotencyConflictError } from '../../src/application/errors/idempotency-conflict.error';
import type { WalletLedgerRepository } from '../../src/application/ports/repositories/wallet-ledger.repository';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { Money } from '../../src/domain/shared/value-objects/money';
import { WagerTransactionFailureCode } from '../../src/domain/wager-transaction/wager-transaction-failure-code';
import { WagerTransactionKind } from '../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../src/domain/wager-transaction/wager-transaction-status';
import { Wallet } from '../../src/domain/wallet/wallet';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { MikroOrmTransactionManager } from '../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmWagerTransactionRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmWalletLedgerRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWalletRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';

const databaseConfigured = [
  process.env.DB_HOST,
  process.env.DB_PORT,
  process.env.DB_NAME,
  process.env.DB_USER,
  process.env.DB_PASSWORD,
].every(Boolean);

describe.skipIf(!databaseConfigured)(
  'ProcessWagerTransactionUseCase PostgreSQL integration',
  () => {
    let orm: MikroORM;

    beforeAll(async () => {
      orm = await MikroORM.init({
        driver: PostgreSqlDriver,
        host: process.env.DB_HOST,
        port: Number(process.env.DB_PORT),
        dbName: process.env.DB_NAME,
        user: process.env.DB_USER,
        password: process.env.DB_PASSWORD,
        entities: [
          WalletEntity,
          WalletLedgerEntryEntity,
          WagerTransactionEntity,
        ],
        metadataProvider: ReflectMetadataProvider,
      });
    });

    afterAll(async () => {
      if (orm) {
        await orm.close();
      }
    });

    it('serializes competing bets on one wallet across database transactions', async () => {
      const context = await createContext(orm);
      const competingContext = createUseCaseContext(orm);

      try {
        const [first, second] = await Promise.all([
          competingContext.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'concurrent-bet-a',
              idempotencyKey: 'concurrent-key-a',
              money: { amount: '80.00', currency: 'BRL' },
            }),
          ),
          context.useCase.execute(
            makeInput(context.walletId, context.playerId, {
              externalTransactionId: 'concurrent-bet-b',
              idempotencyKey: 'concurrent-key-b',
              money: { amount: '80.00', currency: 'BRL' },
            }),
          ),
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
        expect(persisted.transactionCount).toBe(2);
        expect(persisted.ledgerCount).toBe(1);
      } finally {
        await context.cleanup();
      }
    });

    it('commits only one balance movement for concurrent identical requests', async () => {
      const context = await createContext(orm);
      const competingContext = createUseCaseContext(orm);

      try {
        const input = makeInput(context.walletId, context.playerId, {
          externalTransactionId: 'concurrent-idempotent-bet',
          idempotencyKey: 'concurrent-idempotency-key',
          money: { amount: '25.00', currency: 'BRL' },
        });
        const [first, second] = await Promise.all([
          context.useCase.execute(input),
          competingContext.useCase.execute(input),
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
      } finally {
        await context.cleanup();
      }
    });
  },
);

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
      }));
    },
    async cleanup() {
      await persistence.transactionManager.runInTransaction(async () => {
        await persistence.em.nativeDelete(WalletLedgerEntryEntity, {
          walletId,
        });
        await persistence.em.nativeDelete(WagerTransactionEntity, { walletId });
        await persistence.em.nativeDelete(WalletEntity, { id: walletId });
      });
    },
  };
}

function createUseCaseContext(orm: MikroORM) {
  const em = orm.em.fork({ useContext: true });
  const transactionManager = new MikroOrmTransactionManager(em);
  const walletRepository = new MikroOrmWalletRepository(em);
  const ledgerRepository = new MikroOrmWalletLedgerRepository(em);
  const transactionRepository = new MikroOrmWagerTransactionRepository(em);

  return {
    em,
    useCase: new ProcessWagerTransactionUseCase(
      walletRepository,
      ledgerRepository,
      transactionRepository,
      transactionManager,
    ),
    transactionManager,
    walletRepository,
    ledgerRepository,
    transactionRepository,
  };
}

function makeInput(
  walletId: string,
  playerId: string,
  overrides: Partial<{
    externalTransactionId: string;
    idempotencyKey: string;
    money: { amount: string; currency: string };
    kind: WagerTransactionKind;
    referenceExternalTransactionId: string;
  }> = {},
) {
  return {
    providerId: 'integration-provider',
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
