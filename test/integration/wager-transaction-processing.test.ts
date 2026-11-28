import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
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
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { MikroOrmTransactionManager } from '../../src/infrastructure/persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmWagerTransactionRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmWalletLedgerRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWalletRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import {
  hasIntegrationDatabaseEnvironment,
  readIntegrationDatabaseConfig,
} from './helpers/integration-database';

const databaseConfig = hasIntegrationDatabaseEnvironment()
  ? readIntegrationDatabaseConfig()
  : undefined;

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
        expect(persisted.outbox.map((message) => message.eventType)).toEqual([
          'WagerTransactionProcessed',
          'WalletBalanceChanged',
        ]);
        expect(persisted.outbox[1].payload).toMatchObject({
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
    findById: (id) => context.transactionRepository.findById(id),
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
    findByWalletIdAndExternalTransactionId: (walletId, externalTransactionId) =>
      context.transactionRepository.findByWalletIdAndExternalTransactionId(
        walletId,
        externalTransactionId,
      ),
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
    hasProcessedReversal: (referenceTransactionId, kinds) =>
      context.transactionRepository.hasProcessedReversal(
        referenceTransactionId,
        kinds,
      ),
    save: (transaction) => context.transactionRepository.save(transaction),
  };

  const transactionManager: TransactionManager = {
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
        await em.nativeDelete(WalletLedgerEntryEntity, { walletId });
        await em.nativeDelete(WagerTransactionEntity, { walletId });
        await em.nativeDelete(WalletEntity, { id: walletId });
      });
    },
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
