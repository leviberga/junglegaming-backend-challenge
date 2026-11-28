import { describe, expect, it } from 'bun:test';

import { InvalidMoneyError } from '../../../../../../src/domain/shared/errors/invalid-money.error';
import { InvalidWalletError } from '../../../../../../src/domain/shared/errors/invalid-wallet.error';
import { Money } from '../../../../../../src/domain/shared/value-objects/money';
import { WagerTransaction } from '../../../../../../src/domain/wager-transaction/wager-transaction';
import { WagerTransactionKind } from '../../../../../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../../../../../src/domain/wager-transaction/wager-transaction-status';
import { Wallet } from '../../../../../../src/domain/wallet/wallet';
import type { WalletLedgerEntry } from '../../../../../../src/domain/wallet/wallet-ledger-entry';
import type { WagerTransactionRepository } from '../../../../../../src/application/ports/repositories/wager-transaction.repository';
import type { WalletLedgerRepository } from '../../../../../../src/application/ports/repositories/wallet-ledger.repository';
import type { WalletRepository } from '../../../../../../src/application/ports/repositories/wallet.repository';
import type { OutboxRepository } from '../../../../../../src/application/ports/repositories/outbox.repository';
import type { TransactionManager } from '../../../../../../src/application/ports/transaction-manager';
import type { OpenWalletInput } from '../../../../../../src/application/use-cases/wallet/open-wallet/open-wallet.input';
import { OpenWalletUseCase } from '../../../../../../src/application/use-cases/wallet/open-wallet/open-wallet.use-case';
import { OutboxMessage } from '../../../../../../src/domain/messaging/outbox-message';

type Writes = {
  wallets: Wallet[];
  transactions: WagerTransaction[];
  ledgerEntries: WalletLedgerEntry[];
  outboxMessages: OutboxMessage[];
};

type FailurePoint = 'transaction' | 'ledger' | 'outbox';

interface HarnessOptions {
  existingWallet?: Wallet;
  failurePoint?: FailurePoint;
}

const PLAYER_ID = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1';

function createHarness(options: HarnessOptions = {}) {
  let pendingWrites: Writes | undefined;
  let committedWrites: Writes = {
    wallets: [],
    transactions: [],
    ledgerEntries: [],
    outboxMessages: [],
  };
  let transactionCount = 0;
  let flushCount = 0;
  const saveCounts = {
    wallet: 0,
    transaction: 0,
    ledger: 0,
    outbox: 0,
  };

  const transactionManager: TransactionManager = {
    async runInTransactionOrJoin<T>(operation: () => Promise<T>): Promise<T> {
      return this.runInTransaction(operation);
    },
    async runInTransaction<T>(operation: () => Promise<T>): Promise<T> {
      transactionCount += 1;
      const writes: Writes = {
        wallets: [],
        transactions: [],
        ledgerEntries: [],
        outboxMessages: [],
      };
      pendingWrites = writes;

      try {
        const result = await operation();
        committedWrites = writes;
        return result;
      } finally {
        pendingWrites = undefined;
      }
    },
    async flush() {
      if (!pendingWrites) {
        throw new Error('Flush must run inside a transaction');
      }

      flushCount += 1;
    },
  };

  const walletRepository: WalletRepository = {
    async findById() {
      return null;
    },
    async findByIdForUpdate() {
      return null;
    },
    async findByPlayerIdAndCurrency(playerId, currency) {
      if (!pendingWrites) {
        throw new Error('Wallet lookup must run inside a transaction');
      }

      const existing = options.existingWallet;
      return existing?.playerId === playerId && existing.currency === currency
        ? existing
        : null;
    },
    async save(wallet) {
      if (!pendingWrites) {
        throw new Error('Wallet save must run inside a transaction');
      }

      saveCounts.wallet += 1;
      pendingWrites.wallets.push(wallet);
    },
  };

  const transactionRepository: WagerTransactionRepository = {
    async createPendingReferenceJob() {
      throw new Error('Unexpected pending job creation');
    },
    async removePendingReferenceJob() {
      throw new Error('Unexpected pending job removal');
    },
    async isPendingReferenceJobExpired() {
      throw new Error('Unexpected pending job lookup');
    },
    async hasConsistentPendingReferenceEvent() {
      throw new Error('Unexpected pending event validation');
    },
    async findById() {
      return null;
    },
    async findWalletIdById() {
      return null;
    },
    async findByIdForUpdate() {
      return null;
    },
    async savePendingReferenceContext() {
      throw new Error('Unexpected pending context save');
    },
    async findPendingReferenceContext() {
      return null;
    },
    async findByProviderIdAndExternalTransactionId() {
      return null;
    },
    async findByProviderIdAndIdempotencyKey() {
      return null;
    },
    async reserveIdempotencyKey() {
      throw new Error('Unexpected idempotency reservation');
    },
    async hasProcessedReversal() {
      return false;
    },
    async save(transaction) {
      if (!pendingWrites) {
        throw new Error('Transaction save must run inside a transaction');
      }

      saveCounts.transaction += 1;
      if (options.failurePoint === 'transaction') {
        throw new Error('Transaction persistence failed');
      }

      pendingWrites.transactions.push(transaction);
    },
  };

  const ledgerRepository: WalletLedgerRepository = {
    async findByWalletId() {
      return [];
    },
    async save(entry) {
      if (!pendingWrites) {
        throw new Error('Ledger save must run inside a transaction');
      }

      saveCounts.ledger += 1;
      if (options.failurePoint === 'ledger') {
        throw new Error('Ledger persistence failed');
      }

      pendingWrites.ledgerEntries.push(entry);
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
      if (!pendingWrites) {
        throw new Error('Outbox save must run inside a transaction');
      }

      saveCounts.outbox += 1;
      if (options.failurePoint === 'outbox') {
        throw new Error('Outbox persistence failed');
      }

      pendingWrites.outboxMessages.push(message);
    },
  };

  return {
    useCase: new OpenWalletUseCase(
      walletRepository,
      ledgerRepository,
      transactionRepository,
      outboxRepository,
      transactionManager,
    ),
    get committedWrites() {
      return committedWrites;
    },
    get transactionCount() {
      return transactionCount;
    },
    get flushCount() {
      return flushCount;
    },
    saveCounts,
  };
}

function createExistingWallet(): Wallet {
  return Wallet.open({
    id: '0192f291-27dd-7d3f-8071-5f8685deef37',
    playerId: PLAYER_ID,
    initialBalance: Money.zero('BRL'),
    at: new Date('2026-01-01T10:00:00.000Z'),
  }).wallet;
}

function makeInput(amount: string): OpenWalletInput {
  return {
    playerId: PLAYER_ID,
    initialBalance: {
      amount,
      currency: 'BRL',
    },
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

describe('OpenWalletUseCase', () => {
  it('opens a zero-balance wallet without creating an opening transaction or ledger entry', async () => {
    const harness = createHarness();

    const wallet = await harness.useCase.execute(makeInput('0.00'));

    expect(wallet.id).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
    );
    expect(wallet.playerId).toBe(PLAYER_ID);
    expect(wallet.balance.toJSON()).toEqual({
      amount: '0.00',
      currency: 'BRL',
    });
    expect(wallet.version).toBe(1);
    expect(harness.committedWrites.wallets).toEqual([wallet]);
    expect(harness.committedWrites.transactions).toHaveLength(0);
    expect(harness.committedWrites.ledgerEntries).toHaveLength(0);
    expect(harness.committedWrites.outboxMessages).toHaveLength(0);
    expect(harness.transactionCount).toBe(1);
    expect(harness.flushCount).toBe(0);
  });

  it('creates a processed OPENING transaction and balanced CREDIT entry for a positive balance', async () => {
    const harness = createHarness();

    const wallet = await harness.useCase.execute(makeInput('100.00'));
    const [transaction] = harness.committedWrites.transactions;
    const [entry] = harness.committedWrites.ledgerEntries;

    expect(harness.committedWrites.wallets).toEqual([wallet]);
    expect(transaction.kind).toBe(WagerTransactionKind.OPENING);
    expect(transaction.status).toBe(WagerTransactionStatus.PROCESSED);
    expect(transaction.walletId).toBe(wallet.id);
    expect(transaction.playerId).toBe(PLAYER_ID);
    expect(transaction.money.toJSON()).toEqual({
      amount: '100.00',
      currency: 'BRL',
    });
    expect(transaction.payloadHash).toMatch(/^[0-9a-f]{64}$/);
    expect(entry.direction).toBe('CREDIT');
    expect(entry.transactionId).toBe(transaction.id);
    expect(entry.walletId).toBe(wallet.id);
    expect(entry.balanceBefore.toJSON()).toEqual({
      amount: '0.00',
      currency: 'BRL',
    });
    expect(entry.balanceAfter).toEqual(wallet.balance);
    expect(entry.isBalanced()).toBe(true);
    expect(
      harness.committedWrites.outboxMessages.map(
        (message) => message.eventType,
      ),
    ).toEqual(['WagerTransactionProcessed', 'WalletBalanceChanged']);
    expect(harness.committedWrites.outboxMessages[1].payload).toMatchObject({
      eventType: 'WalletBalanceChanged',
      version: 1,
      data: {
        walletId: wallet.id,
        transactionId: transaction.id,
        direction: 'CREDIT',
        money: { amount: '100.00', currency: 'BRL' },
        balanceBefore: { amount: '0.00', currency: 'BRL' },
        balanceAfter: { amount: '100.00', currency: 'BRL' },
        walletVersion: 1,
      },
    });
    expect(harness.transactionCount).toBe(1);
    expect(harness.flushCount).toBe(3);
  });

  it('rejects a duplicate player and currency without saving anything', async () => {
    const harness = createHarness({
      existingWallet: createExistingWallet(),
    });

    const error = await captureRejection(
      harness.useCase.execute(makeInput('10.00')),
    );
    expect(error).toBeInstanceOf(InvalidWalletError);

    expect(harness.saveCounts).toEqual({
      wallet: 0,
      transaction: 0,
      ledger: 0,
      outbox: 0,
    });
    expect(harness.committedWrites.wallets).toHaveLength(0);
    expect(harness.transactionCount).toBe(1);
  });

  it('validates player and money input before opening a database transaction', async () => {
    const harness = createHarness();

    const invalidPlayerError = await captureRejection(
      harness.useCase.execute({
        ...makeInput('10.00'),
        playerId: '  ',
      }),
    );
    const invalidMoneyError = await captureRejection(
      harness.useCase.execute(makeInput('10.001')),
    );

    expect(invalidPlayerError).toBeInstanceOf(InvalidWalletError);
    expect(invalidMoneyError).toBeInstanceOf(InvalidMoneyError);

    expect(harness.transactionCount).toBe(0);
  });

  it('rolls back the wallet when saving the opening transaction fails', async () => {
    const harness = createHarness({ failurePoint: 'transaction' });

    const error = await captureRejection(
      harness.useCase.execute(makeInput('100.00')),
    );

    expect(error.message).toBe('Transaction persistence failed');

    expect(harness.saveCounts).toEqual({
      wallet: 1,
      transaction: 1,
      ledger: 0,
      outbox: 0,
    });
    expect(harness.flushCount).toBe(1);
    expect(harness.committedWrites.wallets).toHaveLength(0);
    expect(harness.committedWrites.transactions).toHaveLength(0);
    expect(harness.committedWrites.ledgerEntries).toHaveLength(0);
    expect(harness.committedWrites.outboxMessages).toHaveLength(0);
  });

  it('rolls back the wallet and opening transaction when saving the ledger fails', async () => {
    const harness = createHarness({ failurePoint: 'ledger' });

    const error = await captureRejection(
      harness.useCase.execute(makeInput('100.00')),
    );

    expect(error.message).toBe('Ledger persistence failed');

    expect(harness.saveCounts).toEqual({
      wallet: 1,
      transaction: 1,
      ledger: 1,
      outbox: 0,
    });
    expect(harness.flushCount).toBe(2);
    expect(harness.committedWrites.wallets).toHaveLength(0);
    expect(harness.committedWrites.transactions).toHaveLength(0);
    expect(harness.committedWrites.ledgerEntries).toHaveLength(0);
    expect(harness.committedWrites.outboxMessages).toHaveLength(0);
  });

  it('rolls back wallet, opening transaction and ledger when outbox persistence fails', async () => {
    const harness = createHarness({ failurePoint: 'outbox' });

    const error = await captureRejection(
      harness.useCase.execute(makeInput('100.00')),
    );

    expect(error.message).toBe('Outbox persistence failed');
    expect(harness.saveCounts).toEqual({
      wallet: 1,
      transaction: 1,
      ledger: 1,
      outbox: 1,
    });
    expect(harness.flushCount).toBe(3);
    expect(harness.committedWrites.wallets).toHaveLength(0);
    expect(harness.committedWrites.transactions).toHaveLength(0);
    expect(harness.committedWrites.ledgerEntries).toHaveLength(0);
    expect(harness.committedWrites.outboxMessages).toHaveLength(0);
  });
});
