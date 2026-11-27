import { describe, expect, it } from 'bun:test';

import { Money } from '../../../../src/domain/shared/value-objects/money';
import { WagerTransactionKind } from '../../../../src/domain/wager-transaction/wager-transaction-kind';
import { WagerTransaction } from '../../../../src/domain/wager-transaction/wager-transaction';
import { WagerTransactionPendingReference } from '../../../../src/domain/messaging/events/wager-transaction-pending-reference.event';
import { WagerTransactionProcessed } from '../../../../src/domain/messaging/events/wager-transaction-processed.event';
import { WagerTransactionRejected } from '../../../../src/domain/messaging/events/wager-transaction-rejected.event';
import { WalletBalanceChanged } from '../../../../src/domain/messaging/events/wallet-balance-changed.event';
import type { EventContext } from '../../../../src/domain/messaging/events/event-context';
import { Wallet } from '../../../../src/domain/wallet/wallet';

const EVENT_CONTEXT: EventContext = {
  correlationId: 'correlation-1',
  causationId: 'command-1',
};
const OCCURRED_AT = new Date('2026-03-01T10:00:00.000Z');

function createTransaction(
  kind: WagerTransactionKind,
  referenceExternalTransactionId?: string,
): WagerTransaction {
  return WagerTransaction.create({
    id: 'transaction-1',
    providerId: 'provider-1',
    externalTransactionId: 'external-1',
    idempotencyKey: 'key-1',
    payloadHash: 'a'.repeat(64),
    walletId: 'wallet-1',
    playerId: 'player-1',
    roundId: 'round-1',
    gameId: 'game-1',
    kind,
    money: Money.from({ amount: '10.25', currency: 'BRL' }),
    referenceExternalTransactionId,
    createdAt: new Date('2026-03-01T09:00:00.000Z'),
  });
}

describe('Integration events', () => {
  it('serializes a processed event with its type, version, context and decimal money strings', () => {
    const transaction = createTransaction(WagerTransactionKind.BET);
    transaction.setResultBalanceSnapshot(
      Money.from({ amount: '89.75', currency: 'BRL' }),
    );
    transaction.markProcessed(OCCURRED_AT);

    const event = WagerTransactionProcessed.from(transaction, EVENT_CONTEXT);
    const envelope = JSON.parse(JSON.stringify(event));

    expect(event.eventType).toBe('WagerTransactionProcessed');
    expect(event.version).toBe(1);
    expect(envelope).toMatchObject({
      eventId: event.eventId,
      eventType: 'WagerTransactionProcessed',
      aggregateId: transaction.id,
      correlationId: EVENT_CONTEXT.correlationId,
      causationId: EVENT_CONTEXT.causationId,
      occurredAt: OCCURRED_AT.toISOString(),
      version: 1,
      data: {
        transactionId: transaction.id,
        kind: WagerTransactionKind.BET,
        money: { amount: '10.25', currency: 'BRL' },
        resultBalance: { amount: '89.75', currency: 'BRL' },
      },
    });
    expect(envelope.data.money.amount).toBe('10.25');
    expect(typeof envelope.data.money.amount).toBe('string');
    expect('referenceTransactionId' in envelope.data).toBe(false);
  });

  it('serializes rejected and pending-reference outcomes with distinct versioned types', () => {
    const rejectedTransaction = createTransaction(WagerTransactionKind.BET);
    rejectedTransaction.setResultBalanceSnapshot(
      Money.from({ amount: '100.00', currency: 'BRL' }),
    );
    rejectedTransaction.reject('INSUFFICIENT_FUNDS');

    const rejected = WagerTransactionRejected.from(
      rejectedTransaction,
      EVENT_CONTEXT,
      OCCURRED_AT,
    );
    const rejectedEnvelope = JSON.parse(JSON.stringify(rejected));

    expect(rejected.eventType).toBe('WagerTransactionRejected');
    expect(rejected.version).toBe(1);
    expect(rejectedEnvelope.data.failureCode).toBe('INSUFFICIENT_FUNDS');
    expect(rejectedEnvelope.occurredAt).toBe(OCCURRED_AT.toISOString());

    const pendingTransaction = createTransaction(
      WagerTransactionKind.REFUND,
      'missing-bet',
    );
    pendingTransaction.setResultBalanceSnapshot(
      Money.from({ amount: '100.00', currency: 'BRL' }),
    );
    pendingTransaction.markPendingReference();

    const pending = WagerTransactionPendingReference.from(
      pendingTransaction,
      EVENT_CONTEXT,
      OCCURRED_AT,
    );
    const pendingEnvelope = JSON.parse(JSON.stringify(pending));

    expect(pending.eventType).toBe('WagerTransactionPendingReference');
    expect(pending.version).toBe(1);
    expect(pendingEnvelope.data.referenceExternalTransactionId).toBe(
      'missing-bet',
    );
    expect(pendingEnvelope.data.money.amount).toBe('10.25');
  });

  it('serializes WalletBalanceChanged with the exact ledger movement snapshot', () => {
    const { wallet, openingEntry } = Wallet.open({
      id: 'wallet-1',
      playerId: 'player-1',
      initialBalance: Money.from({ amount: '10.25', currency: 'BRL' }),
      at: OCCURRED_AT,
      openingTransactionId: 'transaction-1',
      openingEntryId: 'entry-1',
    });
    const event = WalletBalanceChanged.from(
      wallet,
      openingEntry!,
      EVENT_CONTEXT,
    );
    const envelope = JSON.parse(JSON.stringify(event));

    expect(event.eventType).toBe('WalletBalanceChanged');
    expect(event.version).toBe(1);
    expect(envelope).toEqual({
      eventId: event.eventId,
      eventType: 'WalletBalanceChanged',
      aggregateId: wallet.id,
      correlationId: EVENT_CONTEXT.correlationId,
      causationId: EVENT_CONTEXT.causationId,
      occurredAt: OCCURRED_AT.toISOString(),
      version: 1,
      data: {
        walletId: wallet.id,
        transactionId: 'transaction-1',
        direction: 'CREDIT',
        money: { amount: '10.25', currency: 'BRL' },
        balanceBefore: { amount: '0.00', currency: 'BRL' },
        balanceAfter: { amount: '10.25', currency: 'BRL' },
        walletVersion: 1,
      },
    });
  });
});
