import { describe, expect, it } from 'bun:test';

import { ExternalTransactionConflictError } from '../../../../../src/application/errors/external-transaction-conflict.error';
import { IdempotencyConflictError } from '../../../../../src/application/errors/idempotency-conflict.error';
import type { WagerTransactionRepository } from '../../../../../src/application/ports/repositories/wager-transaction.repository';
import type { WalletLedgerRepository } from '../../../../../src/application/ports/repositories/wallet-ledger.repository';
import type { WalletRepository } from '../../../../../src/application/ports/repositories/wallet.repository';
import type { OutboxRepository } from '../../../../../src/application/ports/repositories/outbox.repository';
import type { TransactionManager } from '../../../../../src/application/ports/transaction-manager';
import type { ProcessWagerTransactionInput } from '../../../../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.input';
import { ProcessWagerTransactionUseCase } from '../../../../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { Money } from '../../../../../src/domain/shared/value-objects/money';
import { WagerTransactionFailureCode } from '../../../../../src/domain/wager-transaction/wager-transaction-failure-code';
import { WagerTransactionKind } from '../../../../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../../../../src/domain/wager-transaction/wager-transaction-status';
import { WagerTransaction } from '../../../../../src/domain/wager-transaction/wager-transaction';
import type { WalletLedgerEntry } from '../../../../../src/domain/wallet/wallet-ledger-entry';
import { Wallet } from '../../../../../src/domain/wallet/wallet';
import { OutboxMessage } from '../../../../../src/domain/messaging/outbox-message';
import { createEventContext } from '../../../../../src/application/events/create-event-context';

const PLAYER_ID = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1';
const OTHER_PLAYER_ID = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a2';
const WALLET_ID = '0192f291-27dd-7d3f-8071-5f8685deef37';
const CREATED_AT = new Date('2026-01-01T10:00:00.000Z');

type Writes = {
  wallet?: Wallet;
  transactions: WagerTransaction[];
  ledgerEntries: WalletLedgerEntry[];
  outboxMessages: OutboxMessage[];
};

type FailurePoint = 'transaction' | 'ledger' | 'flush' | 'outbox';

function createWallet(balance = '100.00'): Wallet {
  return Wallet.open({
    id: WALLET_ID,
    playerId: PLAYER_ID,
    initialBalance: Money.from({ amount: balance, currency: 'BRL' }),
    at: CREATED_AT,
    ...(balance === '0.00'
      ? {}
      : {
          openingTransactionId: '0192f291-27dd-7d3f-8071-5f8685deef38',
          openingEntryId: '0192f291-27dd-7d3f-8071-5f8685deef39',
        }),
  }).wallet;
}

function copyWallet(wallet: Wallet): Wallet {
  return Wallet.rehydrate({
    id: wallet.id,
    playerId: wallet.playerId,
    balance: wallet.balance,
    version: wallet.version,
    createdAt: wallet.createdAt,
    updatedAt: wallet.updatedAt,
  });
}

function createHarness(
  options: { failurePoint?: FailurePoint; initialBalance?: string } = {},
) {
  let committedWallet = createWallet(options.initialBalance);
  let committedTransactions: WagerTransaction[] = [];
  let committedLedgerEntries: WalletLedgerEntry[] = [];
  let committedOutboxMessages: OutboxMessage[] = [];
  let currentWrites: Writes | undefined;
  let currentWallet: Wallet | undefined;
  let transactionCount = 0;
  let flushCount = 0;

  const transactionManager: TransactionManager = {
    async runInTransaction<T>(operation: () => Promise<T>): Promise<T> {
      transactionCount += 1;
      currentWallet = copyWallet(committedWallet);
      currentWrites = {
        transactions: [],
        ledgerEntries: [],
        outboxMessages: [],
      };

      try {
        const result = await operation();
        if (currentWrites.wallet) {
          committedWallet = currentWrites.wallet;
        }
        committedTransactions = committedTransactions.concat(
          currentWrites.transactions,
        );
        committedLedgerEntries = committedLedgerEntries.concat(
          currentWrites.ledgerEntries,
        );
        committedOutboxMessages = committedOutboxMessages.concat(
          currentWrites.outboxMessages,
        );

        return result;
      } finally {
        currentWrites = undefined;
        currentWallet = undefined;
      }
    },
    async flush() {
      if (!currentWrites) {
        throw new Error('Flush must run inside a transaction');
      }

      flushCount += 1;
      if (options.failurePoint === 'flush') {
        throw new Error('Flush failed');
      }
    },
  };

  const walletRepository: WalletRepository = {
    async findById() {
      return null;
    },
    async findByIdForUpdate() {
      if (!currentWallet) {
        throw new Error('Wallet lookup must run inside a transaction');
      }

      return currentWallet;
    },
    async findByPlayerIdAndCurrency() {
      return null;
    },
    async save(wallet) {
      if (!currentWrites) {
        throw new Error('Wallet save must run inside a transaction');
      }

      currentWrites.wallet = wallet;
    },
  };

  const transactionRepository: WagerTransactionRepository = {
    async findById() {
      return null;
    },
    async findByProviderIdAndExternalTransactionId(providerId, externalId) {
      return (
        committedTransactions.find(
          (transaction) =>
            transaction.providerId === providerId &&
            transaction.externalTransactionId === externalId,
        ) ?? null
      );
    },
    async findByWalletIdAndExternalTransactionId(walletId, externalId) {
      return committedTransactions.filter(
        (transaction) =>
          transaction.walletId === walletId &&
          transaction.externalTransactionId === externalId,
      );
    },
    async findByProviderIdAndIdempotencyKey(providerId, idempotencyKey) {
      return (
        committedTransactions.find(
          (transaction) =>
            transaction.providerId === providerId &&
            transaction.idempotencyKey === idempotencyKey,
        ) ?? null
      );
    },
    async hasProcessedReversal(referenceTransactionId, kinds) {
      return committedTransactions.some(
        (transaction) =>
          transaction.referenceTransactionId === referenceTransactionId &&
          kinds.includes(transaction.kind) &&
          transaction.status === WagerTransactionStatus.PROCESSED,
      );
    },
    async save(transaction) {
      if (!currentWrites) {
        throw new Error('Transaction save must run inside a transaction');
      }

      if (options.failurePoint === 'transaction') {
        throw new Error('Transaction persistence failed');
      }

      currentWrites.transactions.push(transaction);
    },
  };

  const ledgerRepository: WalletLedgerRepository = {
    async findByWalletId() {
      return committedLedgerEntries;
    },
    async save(entry) {
      if (!currentWrites) {
        throw new Error('Ledger save must run inside a transaction');
      }

      if (options.failurePoint === 'ledger') {
        throw new Error('Ledger persistence failed');
      }

      currentWrites.ledgerEntries.push(entry);
    },
  };

  const outboxRepository: OutboxRepository = {
    async findByEventId() {
      return null;
    },
    async findDueUnpublished() {
      return [];
    },
    async claimDue() {
      return [];
    },
    async markPublished() {
      return false;
    },
    async scheduleRetry() {
      return false;
    },
    async save(message) {
      if (!currentWrites) {
        throw new Error('Outbox save must run inside a transaction');
      }

      if (options.failurePoint === 'outbox') {
        throw new Error('Outbox persistence failed');
      }

      currentWrites.outboxMessages.push(message);
    },
  };

  return {
    useCase: new ProcessWagerTransactionUseCase(
      walletRepository,
      ledgerRepository,
      transactionRepository,
      outboxRepository,
      transactionManager,
    ),
    get wallet() {
      return committedWallet;
    },
    get transactions() {
      return committedTransactions;
    },
    get ledgerEntries() {
      return committedLedgerEntries;
    },
    get outboxMessages() {
      return committedOutboxMessages;
    },
    get transactionCount() {
      return transactionCount;
    },
    get flushCount() {
      return flushCount;
    },
  };
}

function makeInput(
  overrides: Partial<ProcessWagerTransactionInput> = {},
): ProcessWagerTransactionInput {
  return {
    providerId: 'provider-1',
    externalTransactionId: 'external-1',
    idempotencyKey: 'key-1',
    walletId: WALLET_ID,
    playerId: PLAYER_ID,
    roundId: 'round-1',
    gameId: 'game-1',
    kind: WagerTransactionKind.BET,
    money: { amount: '10.00', currency: 'BRL' },
    ...overrides,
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

describe('ProcessWagerTransactionUseCase', () => {
  it('processes a BET atomically and persists the resulting balance snapshot', async () => {
    const harness = createHarness();
    const eventContext = createEventContext({
      correlationId: 'request-correlation',
      causationId: 'provider-command',
    });

    const result = await harness.useCase.execute(makeInput(), eventContext);
    const [transaction] = harness.transactions;
    const [entry] = harness.ledgerEntries;

    expect(result.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(result.idempotentReplay).toBe(false);
    expect(result.balance.toJSON()).toEqual({
      amount: '90.00',
      currency: 'BRL',
    });
    expect(harness.wallet.balance.toJSON()).toEqual(result.balance.toJSON());
    expect(harness.wallet.version).toBe(2);
    expect(transaction.resultBalance?.toJSON()).toEqual(
      result.balance.toJSON(),
    );
    expect(entry.direction).toBe('DEBIT');
    expect(entry.balanceAfter.toJSON()).toEqual(result.balance.toJSON());
    expect(harness.flushCount).toBe(2);
    expect(harness.outboxMessages.map((message) => message.eventType)).toEqual([
      'WagerTransactionProcessed',
      'WalletBalanceChanged',
    ]);
    expect(
      harness.outboxMessages.map((message) => ({
        aggregateType: message.aggregateType,
        aggregateId: message.aggregateId,
        eventVersion: message.eventVersion,
      })),
    ).toEqual([
      {
        aggregateType: 'WagerTransaction',
        aggregateId: transaction.id,
        eventVersion: 1,
      },
      {
        aggregateType: 'Wallet',
        aggregateId: WALLET_ID,
        eventVersion: 1,
      },
    ]);
    expect(
      harness.outboxMessages.map((message) => message.correlationId),
    ).toEqual(['request-correlation', 'request-correlation']);
    expect(
      harness.outboxMessages.map((message) => message.causationId),
    ).toEqual(['provider-command', 'provider-command']);
    expect(harness.outboxMessages[1].payload).toMatchObject({
      eventId: harness.outboxMessages[1].eventId,
      eventType: 'WalletBalanceChanged',
      version: 1,
      data: {
        walletId: WALLET_ID,
        transactionId: transaction.id,
        direction: 'DEBIT',
        money: { amount: '10.00', currency: 'BRL' },
        balanceBefore: { amount: '100.00', currency: 'BRL' },
        balanceAfter: { amount: '90.00', currency: 'BRL' },
        walletVersion: 2,
      },
    });
  });

  it('generates one correlation ID and reuses it across the operation events', async () => {
    const harness = createHarness();

    await harness.useCase.execute(makeInput());

    const correlationIds = harness.outboxMessages.map(
      (message) => message.correlationId,
    );
    expect(correlationIds).toHaveLength(2);
    expect(correlationIds[0]).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
    );
    expect(correlationIds[1]).toBe(correlationIds[0]);
  });

  it('credits WIN transactions and records LOSS without changing the wallet or ledger', async () => {
    const harness = createHarness();
    const win = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'win-1',
        idempotencyKey: 'win-key-1',
        kind: WagerTransactionKind.WIN,
        money: { amount: '20.00', currency: 'BRL' },
      }),
    );
    const versionAfterWin = harness.wallet.version;
    const ledgerCountAfterWin = harness.ledgerEntries.length;
    const loss = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'loss-1',
        idempotencyKey: 'loss-key-1',
        kind: WagerTransactionKind.LOSS,
        money: { amount: '20.00', currency: 'BRL' },
      }),
    );

    expect(win.balance.toJSON()).toEqual({
      amount: '120.00',
      currency: 'BRL',
    });
    expect(loss.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(loss.balance.toJSON()).toEqual(win.balance.toJSON());
    expect(harness.wallet.version).toBe(versionAfterWin);
    expect(harness.ledgerEntries).toHaveLength(ledgerCountAfterWin);
    expect(harness.flushCount).toBe(3);
    expect(harness.outboxMessages[1].payload).toMatchObject({
      data: { direction: 'CREDIT' },
    });
    expect(harness.outboxMessages.map((message) => message.eventType)).toEqual([
      'WagerTransactionProcessed',
      'WalletBalanceChanged',
      'WagerTransactionProcessed',
    ]);
  });

  it('credits a WIN only when its optional reference is a processed BET in the same context', async () => {
    const harness = createHarness();
    const bet = await harness.useCase.execute(makeInput());
    const win = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'win-1',
        idempotencyKey: 'win-key-1',
        kind: WagerTransactionKind.WIN,
        money: { amount: '5.00', currency: 'BRL' },
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(win.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(harness.transactions[1].referenceTransactionId).toBe(
      bet.transactionId,
    );
    expect(win.balance.toJSON()).toEqual({
      amount: '95.00',
      currency: 'BRL',
    });
  });

  it('rejects insufficient BET funds without changing the wallet or ledger', async () => {
    const harness = createHarness();
    const result = await harness.useCase.execute(
      makeInput({ money: { amount: '100.01', currency: 'BRL' } }),
    );

    expect(result.status).toBe(WagerTransactionStatus.REJECTED);
    expect(result.failureCode).toBe(
      WagerTransactionFailureCode.INSUFFICIENT_FUNDS,
    );
    expect(result.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.wallet.version).toBe(1);
    expect(harness.ledgerEntries).toHaveLength(0);
    expect(harness.flushCount).toBe(1);
    expect(harness.outboxMessages.map((message) => message.eventType)).toEqual([
      'WagerTransactionRejected',
    ]);
  });

  it('returns the original result balance on an idempotent replay', async () => {
    const harness = createHarness();
    const input = makeInput();
    const first = await harness.useCase.execute(input);
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'later-win',
        idempotencyKey: 'later-win-key',
        kind: WagerTransactionKind.WIN,
        money: { amount: '50.00', currency: 'BRL' },
      }),
    );
    const replay = await harness.useCase.execute(input);

    expect(replay.idempotentReplay).toBe(true);
    expect(replay.transactionId).toBe(first.transactionId);
    expect(replay.balance.toJSON()).toEqual(first.balance.toJSON());
    expect(harness.ledgerEntries).toHaveLength(2);
    expect(harness.outboxMessages).toHaveLength(4);
  });

  it('uses normalized money and the external ID for replay independently of the idempotency key', async () => {
    const harness = createHarness();
    const first = await harness.useCase.execute(
      makeInput({ money: { amount: '010.00', currency: 'BRL' } }),
    );
    const replay = await harness.useCase.execute(
      makeInput({
        idempotencyKey: 'different-key',
        money: { amount: '10', currency: 'BRL' },
      }),
    );

    expect(replay.idempotentReplay).toBe(true);
    expect(replay.transactionId).toBe(first.transactionId);
    expect(harness.ledgerEntries).toHaveLength(1);
  });

  it('rejects reuse of an idempotency key with a different payload', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());

    const error = await captureRejection(
      harness.useCase.execute(
        makeInput({ money: { amount: '11.00', currency: 'BRL' } }),
      ),
    );

    expect(error).toBeInstanceOf(IdempotencyConflictError);
    expect(harness.transactions).toHaveLength(1);
  });

  it('rejects reuse of an external transaction ID with a different payload', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());

    const error = await captureRejection(
      harness.useCase.execute(
        makeInput({
          idempotencyKey: 'different-key',
          money: { amount: '11.00', currency: 'BRL' },
        }),
      ),
    );

    expect(error).toBeInstanceOf(ExternalTransactionConflictError);
    expect(harness.transactions).toHaveLength(1);
  });

  it('persists missing-reference reversals as PENDING_REFERENCE without changing balance', async () => {
    const harness = createHarness();
    const result = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'not-arrived-yet',
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.PENDING_REFERENCE);
    expect(result.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.wallet.version).toBe(1);
    expect(harness.ledgerEntries).toHaveLength(0);
    expect(harness.flushCount).toBe(1);
    expect(harness.outboxMessages.map((message) => message.eventType)).toEqual([
      'WagerTransactionPendingReference',
    ]);
  });

  it('rejects a matching reference that belongs to another provider', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    const result = await harness.useCase.execute(
      makeInput({
        providerId: 'provider-2',
        externalTransactionId: 'refund-from-provider-2',
        idempotencyKey: 'refund-key-provider-2',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.REJECTED);
    expect(result.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_CONTEXT_MISMATCH,
    );
    expect(harness.wallet.balance.toJSON()).toEqual({
      amount: '90.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries).toHaveLength(1);
  });

  it('processes a REFUND once and rejects a second reversal of the same kind', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    const refund = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );
    const duplicateRefund = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-2',
        idempotencyKey: 'refund-key-2',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(refund.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(refund.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(duplicateRefund.status).toBe(WagerTransactionStatus.REJECTED);
    expect(duplicateRefund.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
    );
    expect(harness.ledgerEntries).toHaveLength(2);
    expect(harness.outboxMessages[2].payload).toMatchObject({
      data: { kind: WagerTransactionKind.REFUND },
    });
    expect(harness.outboxMessages[3].payload).toMatchObject({
      data: { direction: 'CREDIT' },
    });
  });

  it('rejects a ROLLBACK directly on a BET that has already been refunded', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    const rollback = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-1',
        idempotencyKey: 'rollback-key-1',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(rollback.status).toBe(WagerTransactionStatus.REJECTED);
    expect(rollback.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
    );
    expect(harness.wallet.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries).toHaveLength(2);
  });

  it('rejects a REFUND directly on a BET that has already been rolled back', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-1',
        idempotencyKey: 'rollback-key-1',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    const refund = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(refund.status).toBe(WagerTransactionStatus.REJECTED);
    expect(refund.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
    );
    expect(harness.wallet.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries).toHaveLength(2);
  });

  it('allows a ROLLBACK that references a processed REFUND', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    const rollback = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-refund-1',
        idempotencyKey: 'rollback-refund-key-1',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'refund-1',
      }),
    );

    expect(rollback.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(rollback.balance.toJSON()).toEqual({
      amount: '90.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries.map((entry) => entry.direction)).toEqual([
      'DEBIT',
      'CREDIT',
      'DEBIT',
    ]);
    expect(harness.outboxMessages.at(-1)?.eventType).toBe(
      'WalletBalanceChanged',
    );
    expect(harness.outboxMessages.at(-1)?.payload).toMatchObject({
      data: { direction: 'DEBIT' },
    });
  });

  it('rejects a reversal when its amount does not match the reference', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    const result = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        money: { amount: '9.99', currency: 'BRL' },
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.REJECTED);
    expect(result.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_AMOUNT_MISMATCH,
    );
    expect(harness.ledgerEntries).toHaveLength(1);
  });

  it('processes a ROLLBACK of a BET as a credit', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    const result = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-1',
        idempotencyKey: 'rollback-key-1',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(result.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries.map((entry) => entry.direction)).toEqual([
      'DEBIT',
      'CREDIT',
    ]);
    expect(harness.outboxMessages.at(-1)?.payload).toMatchObject({
      data: { direction: 'CREDIT' },
    });
  });

  it('processes a ROLLBACK of a WIN as a debit and reports the ledger balances', async () => {
    const harness = createHarness();
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'win-to-rollback',
        idempotencyKey: 'win-to-rollback-key',
        kind: WagerTransactionKind.WIN,
        money: { amount: '20.00', currency: 'BRL' },
      }),
    );

    const rollback = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-win',
        idempotencyKey: 'rollback-win-key',
        kind: WagerTransactionKind.ROLLBACK,
        money: { amount: '20.00', currency: 'BRL' },
        referenceExternalTransactionId: 'win-to-rollback',
      }),
    );

    expect(rollback.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(rollback.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries[1].direction).toBe('DEBIT');
    expect(harness.outboxMessages.at(-1)?.eventType).toBe(
      'WalletBalanceChanged',
    );
    expect(harness.outboxMessages.at(-1)?.payload).toMatchObject({
      data: {
        direction: 'DEBIT',
        money: { amount: '20.00', currency: 'BRL' },
        balanceBefore: { amount: '120.00', currency: 'BRL' },
        balanceAfter: { amount: '100.00', currency: 'BRL' },
      },
    });
  });

  it('uses a distinct rejection code when a ROLLBACK debit would make the balance negative', async () => {
    const harness = createHarness();
    await harness.useCase.execute(
      makeInput({ money: { amount: '100.00', currency: 'BRL' } }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'win-1',
        idempotencyKey: 'win-key-1',
        kind: WagerTransactionKind.WIN,
        money: { amount: '20.00', currency: 'BRL' },
      }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'bet-2',
        idempotencyKey: 'bet-key-2',
        money: { amount: '20.00', currency: 'BRL' },
      }),
    );
    const rollback = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-win',
        idempotencyKey: 'rollback-win-key',
        kind: WagerTransactionKind.ROLLBACK,
        money: { amount: '20.00', currency: 'BRL' },
        referenceExternalTransactionId: 'win-1',
      }),
    );

    expect(rollback.status).toBe(WagerTransactionStatus.REJECTED);
    expect(rollback.failureCode).toBe(
      WagerTransactionFailureCode.ROLLBACK_INSUFFICIENT_FUNDS,
    );
    expect(rollback.balance.toJSON()).toEqual({
      amount: '0.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries).toHaveLength(3);
  });

  it('rejects a credit overflow without changing the wallet', async () => {
    const harness = createHarness({ initialBalance: '99999999999999999.99' });
    const result = await harness.useCase.execute(
      makeInput({
        kind: WagerTransactionKind.WIN,
        money: { amount: '0.01', currency: 'BRL' },
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.REJECTED);
    expect(result.failureCode).toBe(WagerTransactionFailureCode.MONEY_OVERFLOW);
    expect(result.balance.toJSON()).toEqual({
      amount: '99999999999999999.99',
      currency: 'BRL',
    });
    expect(harness.wallet.version).toBe(1);
    expect(harness.ledgerEntries).toHaveLength(0);
  });

  it('rejects a reference from another round as an auditable transaction', async () => {
    const harness = createHarness();
    await harness.useCase.execute(
      makeInput({
        roundId: 'different-round',
      }),
    );
    const result = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'refund-1',
        idempotencyKey: 'refund-key-1',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'external-1',
      }),
    );

    expect(result.status).toBe(WagerTransactionStatus.REJECTED);
    expect(result.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_CONTEXT_MISMATCH,
    );
    expect(harness.transactions).toHaveLength(2);
  });

  it('rejects player and currency mismatches without moving the wallet', async () => {
    const harness = createHarness();
    const playerMismatch = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'player-mismatch',
        idempotencyKey: 'player-mismatch-key',
        playerId: OTHER_PLAYER_ID,
      }),
    );
    const currencyMismatch = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'currency-mismatch',
        idempotencyKey: 'currency-mismatch-key',
        money: { amount: '10.00', currency: 'USD' },
      }),
    );

    expect(playerMismatch.failureCode).toBe(
      WagerTransactionFailureCode.WALLET_PLAYER_MISMATCH,
    );
    expect(currencyMismatch.failureCode).toBe(
      WagerTransactionFailureCode.CURRENCY_MISMATCH,
    );
    expect(harness.wallet.balance.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(harness.wallet.version).toBe(1);
    expect(harness.ledgerEntries).toHaveLength(0);
  });

  it('does not emit events for validation failures before persistence', async () => {
    const harness = createHarness();

    await captureRejection(
      harness.useCase.execute(
        makeInput({ kind: WagerTransactionKind.OPENING }),
      ),
    );

    expect(harness.transactionCount).toBe(0);
    expect(harness.transactions).toHaveLength(0);
    expect(harness.outboxMessages).toHaveLength(0);
  });

  it('rolls back wallet and transaction writes when transaction, flush, or ledger persistence fails', async () => {
    for (const failurePoint of [
      'transaction',
      'flush',
      'ledger',
      'outbox',
    ] as const) {
      const harness = createHarness({ failurePoint });

      await captureRejection(harness.useCase.execute(makeInput()));

      expect(harness.wallet.balance.toJSON()).toEqual({
        amount: '100.00',
        currency: 'BRL',
      });
      expect(harness.wallet.version).toBe(1);
      expect(harness.transactions).toHaveLength(0);
      expect(harness.ledgerEntries).toHaveLength(0);
      expect(harness.outboxMessages).toHaveLength(0);
    }
  });
});
