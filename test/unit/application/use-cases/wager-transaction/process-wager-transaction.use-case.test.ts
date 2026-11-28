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
import type { EventContext } from '../../../../../src/domain/messaging/events/event-context';

const PLAYER_ID = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1';
const OTHER_PLAYER_ID = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a2';
const WALLET_ID = '0192f291-27dd-7d3f-8071-5f8685deef37';
const CREATED_AT = new Date('2026-01-01T10:00:00.000Z');

type Writes = {
  wallet?: Wallet;
  transactions: WagerTransaction[];
  ledgerEntries: WalletLedgerEntry[];
  outboxMessages: OutboxMessage[];
  contexts: Map<string, EventContext>;
  keys: Map<string, string>;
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
  options: {
    failurePoint?: FailurePoint;
    initialBalance?: string;
    pendingJobExpired?: boolean;
    pendingEventInconsistent?: boolean;
  } = {},
) {
  let committedWallet = createWallet(options.initialBalance);
  let committedTransactions: WagerTransaction[] = [];
  let committedLedgerEntries: WalletLedgerEntry[] = [];
  let committedOutboxMessages: OutboxMessage[] = [];
  const committedKeys = new Map<string, string>();
  let currentWrites: Writes | undefined;
  let currentWallet: Wallet | undefined;
  let transactionCount = 0;
  let flushCount = 0;

  const transactionManager: TransactionManager = {
    async runInTransactionOrJoin<T>(operation: () => Promise<T>): Promise<T> {
      return this.runInTransaction(operation);
    },
    async runInTransaction<T>(operation: () => Promise<T>): Promise<T> {
      transactionCount += 1;
      currentWallet = copyWallet(committedWallet);
      currentWrites = {
        transactions: [],
        ledgerEntries: [],
        outboxMessages: [],
        contexts: new Map(),
        keys: new Map(),
      };

      try {
        const result = await operation();
        if (currentWrites.wallet) {
          committedWallet = currentWrites.wallet;
        }
        for (const transaction of currentWrites.transactions) {
          committedTransactions = committedTransactions.filter(
            (item) => item.id !== transaction.id,
          );
          committedTransactions.push(transaction);
        }
        for (const [id, context] of currentWrites.contexts) {
          committedContexts.set(id, context);
        }
        for (const [key, id] of currentWrites.keys) {
          committedKeys.set(key, id);
        }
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

  const committedContexts = new Map<string, EventContext>();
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
    async createPendingReferenceJob() {
      if (!currentWrites)
        throw new Error('Job creation requires a transaction');
    },
    async removePendingReferenceJob() {
      if (!currentWrites) throw new Error('Job removal requires a transaction');
    },
    async isPendingReferenceJobExpired() {
      return options.pendingJobExpired === true;
    },
    async hasConsistentPendingReferenceEvent(transaction, context) {
      if (options.pendingEventInconsistent) return false;
      return committedOutboxMessages.some(
        (event) =>
          event.aggregateId === transaction.id &&
          event.eventType === 'WagerTransactionPendingReference' &&
          event.correlationId === context.correlationId &&
          event.causationId === context.causationId,
      );
    },
    async findById() {
      return null;
    },
    async findWalletIdById(id) {
      return (
        committedTransactions.find((item) => item.id === id)?.walletId ?? null
      );
    },
    async findByIdForUpdate(id) {
      const item = committedTransactions.find(
        (transaction) => transaction.id === id,
      );
      if (!item) return null;
      return WagerTransaction.rehydrate({
        id: item.id,
        providerId: item.providerId,
        externalTransactionId: item.externalTransactionId,
        idempotencyKey: item.idempotencyKey,
        payloadHash: item.payloadHash,
        walletId: item.walletId,
        playerId: item.playerId,
        roundId: item.roundId,
        gameId: item.gameId,
        kind: item.kind,
        status: item.status,
        money: item.money,
        resultBalance: item.resultBalance,
        referenceExternalTransactionId: item.referenceExternalTransactionId,
        referenceTransactionId: item.referenceTransactionId,
        failureCode: item.failureCode,
        createdAt: item.createdAt,
        processedAt: item.processedAt,
      });
    },
    async savePendingReferenceContext(id, context) {
      if (!currentWrites)
        throw new Error('Context save must run inside a transaction');
      currentWrites.contexts.set(id, { ...context });
    },
    async findPendingReferenceContext(id) {
      return committedContexts.get(id) ?? null;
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
    async findByProviderIdAndIdempotencyKey(providerId, idempotencyKey) {
      const key = JSON.stringify([providerId, idempotencyKey]);
      const id = currentWrites?.keys.get(key) ?? committedKeys.get(key);
      return (
        committedTransactions.find((transaction) => transaction.id === id) ??
        null
      );
    },
    async reserveIdempotencyKey(providerId, idempotencyKey, transactionId) {
      if (!currentWrites)
        throw new Error('Key reservation requires a transaction');
      const key = JSON.stringify([providerId, idempotencyKey]);
      const existing = currentWrites.keys.get(key) ?? committedKeys.get(key);
      if (existing && existing !== transactionId) return false;
      currentWrites.keys.set(key, transactionId);
      return true;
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
      const key = JSON.stringify([
        transaction.providerId,
        transaction.idempotencyKey,
      ]);
      if (!committedKeys.has(key)) currentWrites.keys.set(key, transaction.id);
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

  it('reserves replay keys per provider and rejects their reuse for another operation', async () => {
    const harness = createHarness();
    const first = await harness.useCase.execute(
      makeInput({ externalTransactionId: 'A', idempotencyKey: 'A' }),
    );
    const replay = await harness.useCase.execute(
      makeInput({ externalTransactionId: 'A', idempotencyKey: 'B' }),
    );
    expect(replay.transactionId).toBe(first.transactionId);
    expect(replay.idempotentReplay).toBe(true);

    const conflict = await captureRejection(
      harness.useCase.execute(
        makeInput({ externalTransactionId: 'B', idempotencyKey: 'B' }),
      ),
    );
    expect(conflict).toBeInstanceOf(IdempotencyConflictError);
    const otherProvider = await harness.useCase.execute(
      makeInput({
        providerId: 'provider-2',
        externalTransactionId: 'B',
        idempotencyKey: 'B',
      }),
    );
    expect(otherProvider.idempotentReplay).toBe(false);
    expect(harness.ledgerEntries).toHaveLength(2);
  });

  it('rejects a replay key already associated with a different transaction', async () => {
    const harness = createHarness();
    await harness.useCase.execute(
      makeInput({ externalTransactionId: 'A', idempotencyKey: 'A' }),
    );
    await harness.useCase.execute(
      makeInput({ externalTransactionId: 'B', idempotencyKey: 'B' }),
    );
    const error = await captureRejection(
      harness.useCase.execute(
        makeInput({ externalTransactionId: 'A', idempotencyKey: 'B' }),
      ),
    );
    expect(error).toBeInstanceOf(IdempotencyConflictError);
    expect(harness.ledgerEntries).toHaveLength(2);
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
    it(`reserves a replay alias without side effects for ${scenario.status}`, async () => {
      const harness = createHarness();
      const input = makeInput({
        ...scenario.input,
        idempotencyKey: 'original',
      });
      const first = await harness.useCase.execute(input);
      const events = harness.outboxMessages.length;
      const entries = harness.ledgerEntries.length;
      const replay = await harness.useCase.execute({
        ...input,
        idempotencyKey: 'alias',
      });
      expect(first.status).toBe(scenario.status);
      expect(replay.transactionId).toBe(first.transactionId);
      expect(replay.idempotentReplay).toBe(true);
      expect(harness.outboxMessages).toHaveLength(events);
      expect(harness.ledgerEntries).toHaveLength(entries);
      const conflict = await captureRejection(
        harness.useCase.execute(
          makeInput({
            externalTransactionId: 'another',
            idempotencyKey: 'alias',
          }),
        ),
      );
      expect(conflict).toBeInstanceOf(IdempotencyConflictError);
    });
  }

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

  it('resumes only after the reference exists and preserves context and replay semantics', async () => {
    const harness = createHarness();
    const input = makeInput({
      externalTransactionId: 'refund',
      idempotencyKey: 'refund-key',
      kind: WagerTransactionKind.REFUND,
      referenceExternalTransactionId: 'later-bet',
    });
    const context = createEventContext({
      correlationId: 'original',
      causationId: 'command',
    });
    const pending = await harness.useCase.execute(input, context);
    const missing = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(missing.kind).toBe('still_missing');
    expect(missing.transaction.balance.toJSON().amount).toBe('100.00');
    expect(harness.outboxMessages).toHaveLength(1);
    expect((await harness.useCase.execute(input)).idempotentReplay).toBe(true);

    await harness.useCase.execute(
      makeInput({ externalTransactionId: 'later-bet' }),
    );
    const resumed = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(resumed.kind).toBe('processed');
    expect(resumed.transaction.transactionId).toBe(pending.transactionId);
    expect(resumed.transaction.balance.toJSON().amount).toBe('100.00');
    expect(harness.wallet.version).toBe(3);
    expect(harness.ledgerEntries).toHaveLength(2);
    expect(
      harness.outboxMessages
        .slice(-2)
        .map((event) => [event.correlationId, event.causationId]),
    ).toEqual([
      ['original', 'command'],
      ['original', 'command'],
    ]);
    expect(
      (await harness.useCase.resumePendingReference(pending.transactionId))
        .kind,
    ).toBe('already_terminal');
    const replay = await harness.useCase.execute(input);
    expect(replay.idempotentReplay).toBe(true);
    expect(replay.transactionId).toBe(pending.transactionId);
    expect(replay.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(
      await captureRejection(
        harness.useCase.execute({
          ...input,
          money: { amount: '11.00', currency: 'BRL' },
        }),
      ),
    ).toBeInstanceOf(IdempotencyConflictError);
  });

  it('rejects an expired missing reference without changing the wallet', async () => {
    const harness = createHarness({ pendingJobExpired: true });
    const pending = await harness.useCase.execute(
      makeInput({
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'never-arrived',
      }),
      createEventContext({ correlationId: 'original' }),
    );
    const result = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(result.kind).toBe('rejected');
    expect(result.transaction.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_NOT_FOUND_TIMEOUT,
    );
    expect(harness.wallet.version).toBe(1);
    expect(harness.ledgerEntries).toHaveLength(0);
    expect(harness.outboxMessages.at(-1)?.eventType).toBe(
      'WagerTransactionRejected',
    );
    expect(harness.outboxMessages.at(-1)?.correlationId).toBe('original');
  });

  it('rejects invalid and pending references without creating chains', async () => {
    const harness = createHarness();
    const pending = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback',
        idempotencyKey: 'rollback-key',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'pending-refund',
      }),
      createEventContext({ correlationId: 'without-causation' }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'pending-refund',
        idempotencyKey: 'pending-refund-key',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'missing-bet',
      }),
    );
    const rejected = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(rejected.kind).toBe('rejected');
    expect(rejected.transaction.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_NOT_PROCESSED,
    );
    expect(harness.ledgerEntries).toHaveLength(0);
    const event = harness.outboxMessages.at(-1);
    expect(event?.correlationId).toBe('without-causation');
    expect(event?.causationId).toBeUndefined();
    expect(event?.payload).not.toHaveProperty('causationId');

    const invalid = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'invalid-refund',
        idempotencyKey: 'invalid-refund-key',
        kind: WagerTransactionKind.REFUND,
        referenceExternalTransactionId: 'later-win',
      }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'later-win',
        idempotencyKey: 'later-win-key',
        kind: WagerTransactionKind.WIN,
      }),
    );
    const invalidResult = await harness.useCase.resumePendingReference(
      invalid.transactionId,
    );
    expect(invalidResult.kind).toBe('rejected');
    expect(invalidResult.transaction.failureCode).toBe(
      WagerTransactionFailureCode.INVALID_REFERENCE,
    );
    expect(invalidResult.transaction.balance.toJSON().amount).toBe('110.00');
  });

  it('waits for the correct provider even if another provider has the same external ID', async () => {
    const harness = createHarness();
    await harness.useCase.execute(makeInput());
    const input = makeInput({
      providerId: 'provider-2',
      externalTransactionId: 'refund-from-provider-2',
      idempotencyKey: 'refund-key-provider-2',
      kind: WagerTransactionKind.REFUND,
      referenceExternalTransactionId: 'external-1',
    });
    const result = await harness.useCase.execute(input);
    expect(result.status).toBe(WagerTransactionStatus.PENDING_REFERENCE);
    expect(harness.wallet.balance.toJSON()).toEqual({
      amount: '90.00',
      currency: 'BRL',
    });
    expect(harness.ledgerEntries).toHaveLength(1);
    await harness.useCase.execute(
      makeInput({
        providerId: 'provider-2',
        externalTransactionId: 'external-1',
        idempotencyKey: 'bet-provider-2',
      }),
    );
    const resumed = await harness.useCase.resumePendingReference(
      result.transactionId,
    );
    expect(resumed.kind).toBe('processed');
    expect(harness.wallet.balance.toJSON().amount).toBe('90.00');
    expect(harness.ledgerEntries).toHaveLength(3);
  });

  it('accepts a referenced WIN as pending and credits it exactly once after the BET', async () => {
    const harness = createHarness();
    const input = makeInput({
      externalTransactionId: 'pending-win',
      idempotencyKey: 'win-original',
      kind: WagerTransactionKind.WIN,
      money: { amount: '5.00', currency: 'BRL' },
      referenceExternalTransactionId: 'late-bet',
    });
    const context = createEventContext({
      correlationId: 'win-original-context',
    });
    const pending = await harness.useCase.execute(input, context);
    expect(pending.status).toBe(WagerTransactionStatus.PENDING_REFERENCE);
    expect(pending.balance.toJSON().amount).toBe('100.00');
    expect(harness.ledgerEntries).toHaveLength(0);
    const replay = await harness.useCase.execute({
      ...input,
      idempotencyKey: 'win-alias',
    });
    expect(replay.transactionId).toBe(pending.transactionId);
    expect(replay.idempotentReplay).toBe(true);
    expect(harness.outboxMessages).toHaveLength(1);
    expect(
      (await harness.useCase.resumePendingReference(pending.transactionId))
        .kind,
    ).toBe('still_missing');
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'late-bet',
        idempotencyKey: 'bet-key',
      }),
    );
    const resumed = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(resumed.kind).toBe('processed');
    expect(resumed.transaction.balance.toJSON().amount).toBe('95.00');
    expect(harness.ledgerEntries).toHaveLength(2);
    expect(
      harness.outboxMessages
        .slice(-2)
        .map((event) => [event.eventType, event.correlationId]),
    ).toEqual([
      ['WagerTransactionProcessed', 'win-original-context'],
      ['WalletBalanceChanged', 'win-original-context'],
    ]);
    expect(
      (await harness.useCase.resumePendingReference(pending.transactionId))
        .kind,
    ).toBe('already_terminal');
    expect(
      (await harness.useCase.execute({ ...input, idempotencyKey: 'win-alias' }))
        .status,
    ).toBe(WagerTransactionStatus.PROCESSED);
    expect(harness.ledgerEntries).toHaveLength(2);
    expect(
      await captureRejection(
        harness.useCase.execute(
          makeInput({
            externalTransactionId: 'other',
            idempotencyKey: 'win-alias',
          }),
        ),
      ),
    ).toBeInstanceOf(IdempotencyConflictError);
  });

  it('expires a missing WIN without a credit and retains the current terminal snapshot', async () => {
    const harness = createHarness({ pendingJobExpired: true });
    const input = makeInput({
      externalTransactionId: 'expired-win',
      idempotencyKey: 'expired-win-key',
      kind: WagerTransactionKind.WIN,
      referenceExternalTransactionId: 'missing-bet',
    });
    const pending = await harness.useCase.execute(
      input,
      createEventContext({ correlationId: 'expired-win-context' }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'unrelated-bet',
        idempotencyKey: 'unrelated-bet-key',
      }),
    );
    const rejected = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(rejected.kind).toBe('rejected');
    expect(rejected.transaction.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_NOT_FOUND_TIMEOUT,
    );
    expect(rejected.transaction.balance.toJSON().amount).toBe('90.00');
    expect(harness.ledgerEntries).toHaveLength(1);
    expect(harness.outboxMessages.at(-1)?.eventType).toBe(
      'WagerTransactionRejected',
    );
    expect(harness.outboxMessages.at(-1)?.correlationId).toBe(
      'expired-win-context',
    );
    const replay = await harness.useCase.execute({
      ...input,
      idempotencyKey: 'expired-win-alias',
    });
    expect(replay.status).toBe(WagerTransactionStatus.REJECTED);
    expect(replay.balance.toJSON().amount).toBe('90.00');
  });

  it('refuses to resume a WIN with inconsistent historical event data', async () => {
    const harness = createHarness({ pendingEventInconsistent: true });
    const pending = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'pending-win',
        idempotencyKey: 'pending-win-key',
        kind: WagerTransactionKind.WIN,
        referenceExternalTransactionId: 'late-bet',
      }),
    );
    await harness.useCase.execute(
      makeInput({ externalTransactionId: 'late-bet', idempotencyKey: 'bet' }),
    );
    const before = harness.outboxMessages.length;
    const error = await captureRejection(
      harness.useCase.resumePendingReference(pending.transactionId),
    );
    expect(error.message).toContain(
      'Pending reference event or context inconsistent',
    );
    expect(harness.wallet.balance.toJSON().amount).toBe('90.00');
    expect(harness.ledgerEntries).toHaveLength(1);
    expect(harness.outboxMessages).toHaveLength(before);
    expect(
      harness.transactions.find((t) => t.id === pending.transactionId)?.status,
    ).toBe(WagerTransactionStatus.PENDING_REFERENCE);
  });

  it('rejects a pending WIN when its later reference is not a BET', async () => {
    const harness = createHarness();
    const pending = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'pending-win',
        idempotencyKey: 'pending-win-key',
        kind: WagerTransactionKind.WIN,
        referenceExternalTransactionId: 'later-win',
      }),
    );
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'later-win',
        idempotencyKey: 'later-win-key',
        kind: WagerTransactionKind.WIN,
      }),
    );
    const result = await harness.useCase.resumePendingReference(
      pending.transactionId,
    );
    expect(result.kind).toBe('rejected');
    expect(result.transaction.failureCode).toBe(
      WagerTransactionFailureCode.INVALID_REFERENCE,
    );
    expect(harness.wallet.balance.toJSON().amount).toBe('110.00');
    expect(harness.ledgerEntries).toHaveLength(1);
  });

  it('does not form a pending chain for a ROLLBACK of a pending WIN', async () => {
    const harness = createHarness();
    await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'pending-win',
        idempotencyKey: 'pending-win-key',
        kind: WagerTransactionKind.WIN,
        referenceExternalTransactionId: 'missing-bet',
      }),
    );
    const rollback = await harness.useCase.execute(
      makeInput({
        externalTransactionId: 'rollback-pending-win',
        idempotencyKey: 'rollback-key',
        kind: WagerTransactionKind.ROLLBACK,
        referenceExternalTransactionId: 'pending-win',
      }),
    );
    expect(rollback.status).toBe(WagerTransactionStatus.REJECTED);
    expect(rollback.failureCode).toBe(
      WagerTransactionFailureCode.REFERENCE_NOT_PROCESSED,
    );
    expect(harness.ledgerEntries).toHaveLength(0);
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
