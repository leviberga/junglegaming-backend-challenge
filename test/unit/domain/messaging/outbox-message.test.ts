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

  it('claims a due event and marks it published with its current lease', () => {
    const message = createOutboxMessage();
    const leaseToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const leaseUntil = new Date('2026-03-01T10:02:00.000Z');

    message.claim(leaseToken, leaseUntil, createdAt);
    expect(message.leaseToken).toBe(leaseToken);
    expect(message.leaseUntil).toEqual(leaseUntil);

    message.markPublished(new Date('2026-03-01T10:01:00.000Z'), leaseToken);

    expect(message.publishedAt).toEqual(new Date('2026-03-01T10:01:00.000Z'));
    expect(message.leaseToken).toBeUndefined();
    expect(message.isDue(new Date('2026-03-01T10:03:00.000Z'))).toBe(false);
  });

  it('schedules exponential retries and retains failure metadata', () => {
    const message = createOutboxMessage();
    const firstToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const secondToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8b';
    const leaseDurationMs = 60_000;

    message.claim(
      firstToken,
      new Date(createdAt.getTime() + leaseDurationMs),
      createdAt,
    );
    message.scheduleRetry(createdAt, firstToken, 'broker unavailable', 5_000);

    const firstRetryAt = new Date(createdAt.getTime() + 1_000);
    expect(message.attempts).toBe(1);
    expect(message.nextAttemptAt).toEqual(firstRetryAt);
    expect(message.lastError).toBe('broker unavailable');
    expect(message.leaseToken).toBeUndefined();
    expect(message.isDue(firstRetryAt)).toBe(true);

    message.claim(
      secondToken,
      new Date(firstRetryAt.getTime() + leaseDurationMs),
      firstRetryAt,
    );
    message.scheduleRetry(
      firstRetryAt,
      secondToken,
      'broker unavailable again',
      5_000,
    );

    expect(message.attempts).toBe(2);
    expect(message.nextAttemptAt).toEqual(
      new Date(firstRetryAt.getTime() + 2_000),
    );
    expect(message.lastError).toBe('broker unavailable again');
  });

  it('caps retry backoff at the configured maximum', () => {
    const message = createOutboxMessage();
    const firstToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const retryAt = new Date(createdAt.getTime() + 1_000);
    const secondToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8b';

    message.claim(firstToken, new Date(retryAt.getTime()), createdAt);
    message.scheduleRetry(createdAt, firstToken, 'first failure', 1_500);
    message.claim(secondToken, new Date(retryAt.getTime() + 60_000), retryAt);
    message.scheduleRetry(retryAt, secondToken, 'second failure', 1_500);

    expect(message.nextAttemptAt).toEqual(new Date(retryAt.getTime() + 1_500));
  });

  it('saturates the PostgreSQL attempts counter without stopping retries', () => {
    const message = OutboxMessage.rehydrate({
      ...createOutboxProps(),
      attempts: 2_147_483_646,
    });
    const firstToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const retryAt = new Date(createdAt.getTime() + 5_000);
    const secondToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8b';

    message.claim(
      firstToken,
      new Date(createdAt.getTime() + 60_000),
      createdAt,
    );
    message.scheduleRetry(createdAt, firstToken, 'near integer limit', 5_000);
    expect(message.attempts).toBe(2_147_483_647);
    expect(message.nextAttemptAt).toEqual(retryAt);

    message.claim(secondToken, new Date(retryAt.getTime() + 60_000), retryAt);
    message.scheduleRetry(retryAt, secondToken, 'retry continues', 5_000);

    expect(message.attempts).toBe(2_147_483_647);
    expect(message.nextAttemptAt).toEqual(new Date(retryAt.getTime() + 5_000));
  });

  it('truncates last error to the configured safe character limit', () => {
    const message = createOutboxMessage();
    const leaseToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const error = `${'a'.repeat(4_095)}😀${'b'.repeat(10)}`;

    message.claim(
      leaseToken,
      new Date(createdAt.getTime() + 60_000),
      createdAt,
    );
    message.scheduleRetry(createdAt, leaseToken, error, 5_000);

    expect(Array.from(message.lastError ?? '')).toHaveLength(4_096);
    expect(message.lastError?.endsWith('😀')).toBe(true);
  });

  it('rejects stale lease tokens for publication and retry', () => {
    const message = createOutboxMessage();
    const oldToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const currentToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8b';
    const leaseDurationMs = 60_000;

    message.claim(
      oldToken,
      new Date(createdAt.getTime() + leaseDurationMs),
      createdAt,
    );
    const expiredAt = new Date(createdAt.getTime() + leaseDurationMs);
    message.claim(
      currentToken,
      new Date(expiredAt.getTime() + leaseDurationMs),
      expiredAt,
    );

    expect(() => message.markPublished(expiredAt, oldToken)).toThrow(
      OutboxMessageError,
    );
    expect(() =>
      message.scheduleRetry(expiredAt, oldToken, 'stale failure', 5_000),
    ).toThrow(OutboxMessageError);
    expect(message.leaseToken).toBe(currentToken);
    expect(message.publishedAt).toBeUndefined();
    expect(message.attempts).toBe(0);
  });

  it('rejects malformed lease tokens in claim, publication, and retry', () => {
    const message = createOutboxMessage();
    const validToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';
    const invalidToken = 'not-a-uuid';
    const leaseUntil = new Date('2026-03-01T10:02:00.000Z');
    const at = new Date('2026-03-01T10:01:00.000Z');

    expect(() => message.claim(invalidToken, leaseUntil, createdAt)).toThrow(
      OutboxMessageError,
    );

    message.claim(validToken, leaseUntil, createdAt);
    expect(() => message.markPublished(at, invalidToken)).toThrow(
      OutboxMessageError,
    );
    expect(() =>
      message.scheduleRetry(at, invalidToken, 'failure', 5_000),
    ).toThrow(OutboxMessageError);
  });

  it('does not allow a published event to be claimed again', () => {
    const message = createOutboxMessage();
    const leaseToken = '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8a';

    message.claim(leaseToken, new Date('2026-03-01T10:02:00.000Z'), createdAt);
    message.markPublished(new Date('2026-03-01T10:01:00.000Z'), leaseToken);

    expect(() =>
      message.claim(
        '98b26556-7a17-4e51-9fbe-2e4ebdf2fc8b',
        new Date('2026-03-01T10:04:00.000Z'),
        new Date('2026-03-01T10:03:00.000Z'),
      ),
    ).toThrow(OutboxMessageError);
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
