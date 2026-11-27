import { describe, expect, it } from 'bun:test';

import { OutboxMessage } from '../../../../src/domain/messaging/outbox-message';
import { OutboxMessageError } from '../../../../src/domain/messaging/outbox-message.error';
import type { OutboxMessageProps } from '../../../../src/domain/messaging/outbox-message.props';

const createdAt = new Date('2026-03-01T10:00:00.000Z');

function createOutboxMessage(
  overrides: Partial<OutboxMessageProps> = {},
): OutboxMessage {
  return OutboxMessage.enqueue({
    id: 'c9fc73a6-144b-4d06-b0d7-079d5dc8e725',
    eventId: 'event-1',
    eventType: 'wager.processed',
    eventVersion: 1,
    aggregateType: 'wager-transaction',
    aggregateId: 'transaction-1',
    payload: {
      amount: { amount: '12.50', currency: 'BRL' },
    },
    occurredAt: createdAt,
    createdAt,
    ...overrides,
  });
}

describe('OutboxMessage', () => {
  it('creates a due unpublished event with zero attempts', () => {
    const message = createOutboxMessage();

    expect(message.attempts).toBe(0);
    expect(message.nextAttemptAt).toEqual(createdAt);
    expect(message.isDue(createdAt)).toBe(true);
    expect(message.payload).toEqual({
      amount: { amount: '12.50', currency: 'BRL' },
    });
  });

  it('excludes events with an active lease and includes expired leases', () => {
    const activeLease = OutboxMessage.rehydrate({
      ...createOutboxProps(),
      leaseToken: '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a',
      leaseUntil: new Date('2026-03-01T10:02:00.000Z'),
    });
    const expiredLease = OutboxMessage.rehydrate({
      ...createOutboxProps(),
      leaseToken: '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a',
      leaseUntil: new Date('2026-03-01T09:59:00.000Z'),
    });

    expect(activeLease.isDue(createdAt)).toBe(false);
    expect(expiredLease.isDue(createdAt)).toBe(true);
  });

  it('marks an event published and releases its lease', () => {
    const message = OutboxMessage.rehydrate({
      ...createOutboxProps(),
      leaseToken: '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a',
      leaseUntil: new Date('2026-03-01T10:02:00.000Z'),
    });

    message.markPublished(new Date('2026-03-01T10:01:00.000Z'));

    expect(message.publishedAt).toEqual(new Date('2026-03-01T10:01:00.000Z'));
    expect(message.leaseToken).toBeUndefined();
    expect(message.isDue(new Date('2026-03-01T10:03:00.000Z'))).toBe(false);
  });

  it('rejects invalid versions, attempts, and incomplete leases', () => {
    expect(() => createOutboxMessage({ eventVersion: 0 })).toThrow(
      OutboxMessageError,
    );
    expect(() =>
      OutboxMessage.rehydrate({ ...createOutboxProps(), attempts: -1 }),
    ).toThrow(OutboxMessageError);
    expect(() =>
      OutboxMessage.rehydrate({
        ...createOutboxProps(),
        leaseToken: '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a',
      }),
    ).toThrow(OutboxMessageError);
  });

  it('enforces varchar(255) limits for Outbox identifiers', () => {
    const maximumLengthIdentifier = 'a'.repeat(255);
    const tooLongIdentifier = 'a'.repeat(256);
    expect(() =>
      OutboxMessage.rehydrate({
        ...createOutboxProps(),
        eventId: maximumLengthIdentifier,
        eventType: maximumLengthIdentifier,
        aggregateType: maximumLengthIdentifier,
        aggregateId: maximumLengthIdentifier,
        correlationId: maximumLengthIdentifier,
        causationId: maximumLengthIdentifier,
      }),
    ).not.toThrow();

    const oversizedFields = [
      { eventId: tooLongIdentifier },
      { eventType: tooLongIdentifier },
      { aggregateType: tooLongIdentifier },
      { aggregateId: tooLongIdentifier },
      { correlationId: tooLongIdentifier },
      { causationId: tooLongIdentifier },
    ];

    for (const field of oversizedFields) {
      expect(() =>
        OutboxMessage.rehydrate({ ...createOutboxProps(), ...field }),
      ).toThrow(OutboxMessageError);
    }
  });
});

function createOutboxProps(): OutboxMessageProps {
  return {
    id: 'c9fc73a6-144b-4d06-b0d7-079d5dc8e725',
    eventId: 'event-1',
    eventType: 'wager.processed',
    eventVersion: 1,
    aggregateType: 'wager-transaction',
    aggregateId: 'transaction-1',
    payload: {
      amount: { amount: '12.50', currency: 'BRL' },
    },
    occurredAt: createdAt,
    createdAt,
  };
}
