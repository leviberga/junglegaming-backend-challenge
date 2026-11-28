import { describe, expect, it } from 'bun:test';
import { Money } from '../../../../src/domain/shared/value-objects/money';
import { WagerTransaction } from '../../../../src/domain/wager-transaction/wager-transaction';
import { WagerTransactionKind as Kind } from '../../../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus as Status } from '../../../../src/domain/wager-transaction/wager-transaction-status';
import { LedgerDirection } from '../../../../src/domain/wager-transaction/ledger-direction';
import { InvalidTransactionStateError } from '../../../../src/domain/wager-transaction/invalid-transaction-state.error';

function createTransaction(
  kind: Kind = Kind.BET,
  referenceExternalTransactionId?: string,
  createdAt = new Date('2026-01-01T10:00:00.000Z'),
) {
  return WagerTransaction.create({
    id: 'transaction-1',
    providerId: 'provider-1',
    externalTransactionId: 'external-1',
    idempotencyKey: 'idempotency-1',
    payloadHash: 'hash-1',
    walletId: 'wallet-1',
    playerId: 'player-1',
    roundId: 'round-1',
    gameId: 'game-1',
    kind,
    money: Money.from({ amount: '10.00', currency: 'BRL' }),
    referenceExternalTransactionId,
    createdAt,
  });
}

describe('WagerTransaction', () => {
  describe('create', () => {
    it('should create a transaction with PENDING status', () => {
      const transaction = createTransaction();

      expect(transaction.status).toBe(Status.PENDING);
    });

    it('should reject OPENING transactions', () => {
      expect(() => createTransaction(Kind.OPENING)).toThrow();
    });

    it('should allow a WIN to reference an external transaction', () => {
      const transaction = createTransaction(Kind.WIN, 'external-bet');

      expect(transaction.referenceExternalTransactionId).toBe('external-bet');
    });

    it('should reject zero amounts', () => {
      expect(() =>
        WagerTransaction.create({
          id: 'transaction-1',
          providerId: 'provider-1',
          externalTransactionId: 'external-1',
          idempotencyKey: 'idempotency-1',
          payloadHash: 'hash-1',
          walletId: 'wallet-1',
          playerId: 'player-1',
          roundId: 'round-1',
          gameId: 'game-1',
          kind: Kind.BET,
          money: Money.zero('BRL'),
          createdAt: new Date(),
        }),
      ).toThrow();
    });

    it('should require a reference for REFUND', () => {
      expect(() => createTransaction(Kind.REFUND)).toThrow();
    });

    it('should require a reference for ROLLBACK', () => {
      expect(() => createTransaction(Kind.ROLLBACK)).toThrow();
    });

    it('should reject a blank external reference', () => {
      expect(() => createTransaction(Kind.REFUND, '   ')).toThrow();
      expect(() => createTransaction(Kind.WIN, '   ')).toThrow();
    });

    it('should reject references for BET', () => {
      expect(() => createTransaction(Kind.BET, 'external-reference')).toThrow();
    });

    it('should accept a REFUND with a reference', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');

      expect(transaction.requiresReference()).toBe(true);
    });
    it('should create an OPENING transaction through the internal factory', () => {
      const transaction = WagerTransaction.createOpening({
        id: 'opening-1',
        providerId: 'internal',
        externalTransactionId: 'opening-external-1',
        idempotencyKey: 'opening-key-1',
        payloadHash: 'opening-hash-1',
        walletId: 'wallet-1',
        playerId: 'player-1',
        roundId: 'opening-round',
        gameId: 'opening-game',
        kind: Kind.OPENING,
        money: Money.from({ amount: '100.00', currency: 'BRL' }),
        createdAt: new Date('2026-01-01T10:00:00.000Z'),
      });

      expect(transaction.kind).toBe(Kind.OPENING);
      expect(transaction.status).toBe(Status.PENDING);
    });

    it('should reject non-OPENING transactions through the internal factory', () => {
      expect(() =>
        WagerTransaction.createOpening({
          id: 'transaction-1',
          providerId: 'provider-1',
          externalTransactionId: 'external-1',
          idempotencyKey: 'key-1',
          payloadHash: 'hash-1',
          walletId: 'wallet-1',
          playerId: 'player-1',
          roundId: 'round-1',
          gameId: 'game-1',
          kind: Kind.BET,
          money: Money.from({ amount: '10.00', currency: 'BRL' }),
          createdAt: new Date(),
        }),
      ).toThrow();
    });

    it('should not retain a mutable creation date supplied by the caller', () => {
      const createdAt = new Date('2026-01-01T10:00:00.000Z');
      const transaction = createTransaction(Kind.BET, undefined, createdAt);

      createdAt.setFullYear(2025);

      expect(transaction.createdAt).toEqual(
        new Date('2026-01-01T10:00:00.000Z'),
      );
    });

    it('should snapshot rehydrated state', () => {
      const original = createTransaction();
      const state = {
        id: original.id,
        providerId: original.providerId,
        externalTransactionId: original.externalTransactionId,
        idempotencyKey: original.idempotencyKey,
        payloadHash: original.payloadHash,
        walletId: original.walletId,
        playerId: original.playerId,
        roundId: original.roundId,
        gameId: original.gameId,
        kind: original.kind,
        money: original.money,
        referenceExternalTransactionId: original.referenceExternalTransactionId,
        status: original.status,
        createdAt: original.createdAt,
      };
      const rehydrated = WagerTransaction.rehydrate(state);

      state.status = Status.REJECTED;
      state.createdAt.setFullYear(2025);

      expect(rehydrated.status).toBe(Status.PENDING);
      expect(rehydrated.createdAt).toEqual(
        new Date('2026-01-01T10:00:00.000Z'),
      );
    });
  });

  describe('status transitions', () => {
    it('should store exactly one non-negative result balance snapshot', () => {
      const transaction = createTransaction();
      const balance = Money.from({ amount: '25.00', currency: 'BRL' });

      transaction.setResultBalanceSnapshot(balance);

      expect(transaction.resultBalance?.toJSON()).toEqual(balance.toJSON());
      expect(() =>
        transaction.setResultBalanceSnapshot(Money.zero('BRL')),
      ).toThrow();
    });

    it('should reject a negative result balance snapshot', () => {
      const transaction = createTransaction();
      const negativeBalance = Money.zero('BRL').subtract(
        Money.from({ amount: '1.00', currency: 'BRL' }),
      );

      expect(() =>
        transaction.setResultBalanceSnapshot(negativeBalance),
      ).toThrow();
    });

    it('should mark a transaction as processed', () => {
      const transaction = createTransaction();

      transaction.markProcessed(new Date('2026-01-01T10:01:00.000Z'));

      expect(transaction.status).toBe(Status.PROCESSED);
    });

    it('should mark a transaction as pending reference', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');

      transaction.markPendingReference();

      expect(transaction.status).toBe(Status.PENDING_REFERENCE);
    });

    it('allows only a referenced WIN to await and complete its reference', () => {
      const withoutReference = createTransaction(Kind.WIN);
      expect(withoutReference.requiresReference()).toBe(false);
      expect(() => withoutReference.markPendingReference()).toThrow();
      withoutReference.markProcessed(new Date('2026-01-01T10:01:00Z'));
      expect(withoutReference.status).toBe(Status.PROCESSED);

      const win = createTransaction(Kind.WIN, 'external-bet');
      expect(win.requiresReference()).toBe(false);
      expect(() =>
        win.markProcessed(new Date('2026-01-01T10:01:00Z')),
      ).toThrow();
      win.setResultBalanceSnapshot(Money.zero('BRL'));
      win.markPendingReference();
      expect(() =>
        win.completePendingReference(
          Money.zero('BRL'),
          new Date('2026-01-01T10:01:00Z'),
          ' ',
        ),
      ).toThrow();
      win.completePendingReference(
        Money.from({ amount: '5.00', currency: 'BRL' }),
        new Date('2026-01-01T10:01:00Z'),
        'internal-bet',
      );
      expect(win.referenceTransactionId).toBe('internal-bet');
      expect(win.status).toBe(Status.PROCESSED);
    });

    it('should process a referenced transaction', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');

      transaction.setResultBalanceSnapshot(Money.zero('BRL'));
      transaction.markPendingReference();
      transaction.completePendingReference(
        Money.zero('BRL'),
        new Date('2026-01-01T10:01:00.000Z'),
        'internal-bet-id',
      );

      expect(transaction.status).toBe(Status.PROCESSED);
      expect(transaction.referenceTransactionId).toBe('internal-bet-id');
    });

    it('validates a pending completion before changing its snapshot or status', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');
      const original = Money.from({ amount: '100.00', currency: 'BRL' });
      const terminal = Money.from({ amount: '75.00', currency: 'BRL' });
      transaction.setResultBalanceSnapshot(original);
      transaction.markPendingReference();

      expect(() =>
        transaction.completePendingReference(
          terminal,
          new Date('2025-01-01'),
          'bet',
        ),
      ).toThrow();
      expect(() =>
        transaction.completePendingReference(
          terminal,
          new Date('2026-01-01T10:01:00Z'),
          ' ',
        ),
      ).toThrow();
      expect(() => transaction.rejectPendingReference(terminal, ' ')).toThrow();
      const negative = Money.zero('BRL').subtract(
        Money.from({ amount: '1.00', currency: 'BRL' }),
      );
      expect(() =>
        transaction.completePendingReference(
          negative,
          new Date('2026-01-01T10:01:00Z'),
          'bet',
        ),
      ).toThrow();
      expect(() =>
        transaction.rejectPendingReference(negative, 'INVALID'),
      ).toThrow();
      expect(() => transaction.setResultBalanceSnapshot(terminal)).toThrow();
      expect(() => transaction.markProcessed(new Date(), 'bet')).toThrow();
      expect(() => transaction.reject('INVALID')).toThrow();
      expect(transaction.status).toBe(Status.PENDING_REFERENCE);
      expect(transaction.resultBalance?.toJSON()).toEqual(original.toJSON());
      expect(transaction.processedAt).toBeUndefined();
      expect(transaction.failureCode).toBeUndefined();

      transaction.completePendingReference(
        terminal,
        new Date('2026-01-01T10:01:00Z'),
        'bet',
      );
      expect(transaction.resultBalance?.toJSON()).toEqual(terminal.toJSON());
      expect(() =>
        transaction.rejectPendingReference(original, 'INVALID'),
      ).toThrow();
      expect(() =>
        transaction.completePendingReference(original, new Date(), 'bet'),
      ).toThrow();
      expect(transaction.status).toBe(Status.PROCESSED);
      expect(transaction.resultBalance?.toJSON()).toEqual(terminal.toJSON());
    });

    it('requires an earlier snapshot and atomically records a terminal rejection', () => {
      const missing = createTransaction(Kind.REFUND, 'external-bet');
      missing.markPendingReference();
      expect(() =>
        missing.rejectPendingReference(Money.zero('BRL'), 'INVALID'),
      ).toThrow();
      expect(missing.status).toBe(Status.PENDING_REFERENCE);
      expect(missing.resultBalance).toBeUndefined();

      const transaction = createTransaction(Kind.ROLLBACK, 'external-win');
      transaction.setResultBalanceSnapshot(
        Money.from({ amount: '100.00', currency: 'BRL' }),
      );
      transaction.markPendingReference();
      const balance = Money.from({ amount: '75.00', currency: 'BRL' });
      transaction.rejectPendingReference(balance, 'INVALID_REFERENCE');
      expect(transaction.status).toBe(Status.REJECTED);
      expect(transaction.failureCode).toBe('INVALID_REFERENCE');
      expect(transaction.resultBalance?.toJSON()).toEqual(balance.toJSON());
      expect(() =>
        transaction.rejectPendingReference(Money.zero('BRL'), 'INVALID'),
      ).toThrow();
      expect(transaction.resultBalance?.toJSON()).toEqual(balance.toJSON());
    });

    it('should reject a transaction', () => {
      const transaction = createTransaction();

      transaction.reject('INSUFFICIENT_FUNDS');

      expect(transaction.status).toBe(Status.REJECTED);
      expect(transaction.failureCode).toBe('INSUFFICIENT_FUNDS');
    });

    it('should fail a transaction', () => {
      const transaction = createTransaction();

      transaction.fail('INTERNAL_ERROR');

      expect(transaction.status).toBe(Status.FAILED);
    });

    it('should not allow changing a terminal transaction', () => {
      const transaction = createTransaction();

      transaction.reject('INVALID');

      expect(() => transaction.markProcessed(new Date())).toThrow();
    });

    it('should reject processing before creation date', () => {
      const transaction = createTransaction();

      expect(() =>
        transaction.markProcessed(new Date('2025-12-31T10:00:00.000Z')),
      ).toThrow();
    });

    it('should require an internal reference when processing REFUND', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');

      expect(() =>
        transaction.markProcessed(new Date('2026-01-01T10:01:00.000Z')),
      ).toThrow();
    });

    it('should reject a blank internal reference when processing REFUND', () => {
      const transaction = createTransaction(Kind.REFUND, 'external-bet');

      expect(() =>
        transaction.markProcessed(new Date('2026-01-01T10:01:00.000Z'), '   '),
      ).toThrow();
    });

    it('should allow a WIN to record its resolved internal reference', () => {
      const transaction = createTransaction(Kind.WIN, 'external-bet');

      transaction.markProcessed(
        new Date('2026-01-01T10:01:00.000Z'),
        'internal-bet-id',
      );

      expect(transaction.referenceTransactionId).toBe('internal-bet-id');
    });

    it('should reject an internal reference for BET', () => {
      const transaction = createTransaction();

      expect(() =>
        transaction.markProcessed(
          new Date('2026-01-01T10:01:00.000Z'),
          'internal-reference',
        ),
      ).toThrow();
    });

    it('should report terminal-state transitions with a dedicated domain error', () => {
      const transaction = createTransaction();
      transaction.reject('INVALID');

      expect(() => transaction.fail('INTERNAL_ERROR')).toThrow(
        InvalidTransactionStateError,
      );
    });
  });

  describe('ledger direction', () => {
    it('should return DEBIT for BET', () => {
      expect(createTransaction(Kind.BET).ledgerDirectionFor()).toBe(
        LedgerDirection.DEBIT,
      );
    });

    it('should return CREDIT for WIN', () => {
      expect(createTransaction(Kind.WIN).ledgerDirectionFor()).toBe(
        LedgerDirection.CREDIT,
      );
    });

    it('should reject a WIN reference that is not a BET', () => {
      const win = createTransaction(Kind.WIN, 'external-refund');
      const refund = createTransaction(Kind.REFUND, 'external-bet');

      expect(() => win.ledgerDirectionFor(refund)).toThrow();
    });

    it('should return undefined for LOSS', () => {
      expect(createTransaction(Kind.LOSS).ledgerDirectionFor()).toBeUndefined();
    });

    it('should return CREDIT for REFUND referencing BET', () => {
      const refund = createTransaction(Kind.REFUND, 'external-bet');
      const bet = createTransaction(Kind.BET);

      expect(refund.ledgerDirectionFor(bet)).toBe(LedgerDirection.CREDIT);
    });

    it('should reject REFUND referencing WIN', () => {
      const refund = createTransaction(Kind.REFUND, 'external-win');
      const win = createTransaction(Kind.WIN);

      expect(() => refund.ledgerDirectionFor(win)).toThrow();
    });

    it('should return CREDIT for ROLLBACK referencing BET', () => {
      const rollback = createTransaction(Kind.ROLLBACK, 'external-bet');
      const bet = createTransaction(Kind.BET);

      expect(rollback.ledgerDirectionFor(bet)).toBe(LedgerDirection.CREDIT);
    });

    it('should return DEBIT for ROLLBACK referencing WIN', () => {
      const rollback = createTransaction(Kind.ROLLBACK, 'external-win');
      const win = createTransaction(Kind.WIN);

      expect(rollback.ledgerDirectionFor(win)).toBe(LedgerDirection.DEBIT);
    });

    it('should return DEBIT for ROLLBACK referencing REFUND', () => {
      const rollback = createTransaction(Kind.ROLLBACK, 'external-refund');
      const refund = createTransaction(Kind.REFUND, 'external-bet');

      expect(rollback.ledgerDirectionFor(refund)).toBe(LedgerDirection.DEBIT);
    });

    it('should reject ROLLBACK without a reference', () => {
      const rollback = createTransaction(Kind.ROLLBACK, 'external-bet');

      expect(() => rollback.ledgerDirectionFor()).toThrow();
    });
  });
  describe('queries', () => {
    it('should identify terminal statuses', () => {
      const transaction = createTransaction();

      expect(transaction.isTerminal()).toBe(false);

      transaction.markProcessed(new Date('2026-01-01T10:01:00.000Z'));

      expect(transaction.isTerminal()).toBe(true);
    });

    it('should compare payload hashes', () => {
      const transaction = createTransaction();

      expect(transaction.matchesPayload('hash-1')).toBe(true);
      expect(transaction.matchesPayload('different-hash')).toBe(false);
    });

    it('should not affect balance for LOSS', () => {
      expect(createTransaction(Kind.LOSS).affectsBalance()).toBe(false);
    });

    it('should affect balance for BET', () => {
      expect(createTransaction(Kind.BET).affectsBalance()).toBe(true);
    });
  });
});
