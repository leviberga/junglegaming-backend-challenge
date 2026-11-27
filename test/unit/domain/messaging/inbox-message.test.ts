import { describe, expect, it } from 'bun:test';

import { InboxMessagePayloadConflictError } from '../../../../src/domain/messaging/inbox-message-payload-conflict.error';
import { InboxMessage } from '../../../../src/domain/messaging/inbox-message';
import { InboxMessageError } from '../../../../src/domain/messaging/inbox-message.error';
import type { InboxMessageProps } from '../../../../src/domain/messaging/inbox-message.props';
import type { ReceiveInboxMessageProps } from '../../../../src/domain/messaging/inbox-message.props';

const receivedAt = new Date('2026-03-01T10:00:00.000Z');
const payloadHash = 'a'.repeat(64);

function createInboxMessage(overrides: Partial<ReceiveInboxMessageProps> = {}) {
  return InboxMessage.receive(createInboxProps(overrides));
}

function createInboxProps(
  overrides: Partial<InboxMessageProps> = {},
): InboxMessageProps {
  return {
    id: 'b6f3354b-62eb-46b3-9c60-2409de1f8d72',
    consumerName: 'wager-processor',
    messageId: 'provider-message-1',
    payloadHash,
    payload: {
      transactionId: 'external-1',
      amount: { amount: '12.50', currency: 'BRL' },
    },
    receivedAt,
    ...overrides,
  };
}

describe('InboxMessage', () => {
  it('creates a received message and snapshots its JSON payload', () => {
    const payload = { amount: { amount: '12.50', currency: 'BRL' } };
    const message = createInboxMessage({ payload });

    payload.amount.amount = '99.00';

    expect(message.isProcessed).toBe(false);
    expect(message.payload).toEqual({
      amount: { amount: '12.50', currency: 'BRL' },
    });
  });

  it('detects a reused logical identity with a different payload hash', () => {
    const message = createInboxMessage();

    expect(() => message.assertPayloadHashMatches('b'.repeat(64))).toThrow(
      InboxMessagePayloadConflictError,
    );
  });

  it('marks a message processed once and rejects processing before receipt', () => {
    const message = createInboxMessage();

    expect(() =>
      message.markProcessed(new Date('2026-03-01T09:59:59.000Z')),
    ).toThrow(InboxMessageError);

    message.markProcessed(new Date('2026-03-01T10:01:00.000Z'));

    expect(message.isProcessed).toBe(true);
    expect(message.processedAt).toEqual(new Date('2026-03-01T10:01:00.000Z'));
    expect(() =>
      message.markProcessed(new Date('2026-03-01T10:02:00.000Z')),
    ).toThrow(InboxMessageError);
  });

  it('rejects invalid hashes and non-JSON payload values', () => {
    expect(() => createInboxMessage({ payloadHash: 'invalid' })).toThrow(
      InboxMessageError,
    );
    expect(() =>
      createInboxMessage({ payload: { amount: Number.NaN } }),
    ).toThrow();
  });

  it('rehydrates a processed message when its processing date is valid', () => {
    const message = InboxMessage.rehydrate(
      createInboxProps({ processedAt: receivedAt }),
    );

    expect(message.isProcessed).toBe(true);
    expect(message.processedAt).toEqual(receivedAt);
  });

  it('validates hashes and identifiers when rehydrating', () => {
    expect(() =>
      InboxMessage.rehydrate(createInboxProps({ payloadHash: 'invalid' })),
    ).toThrow(InboxMessageError);

    for (const field of ['id', 'consumerName', 'messageId'] as const) {
      expect(() =>
        InboxMessage.rehydrate(createInboxProps({ [field]: '   ' })),
      ).toThrow(InboxMessageError);
    }
  });

  it('validates receipt and processing dates when rehydrating', () => {
    expect(() =>
      InboxMessage.rehydrate(
        createInboxProps({ receivedAt: new Date(Number.NaN) }),
      ),
    ).toThrow(InboxMessageError);
    expect(() =>
      InboxMessage.rehydrate(
        createInboxProps({ processedAt: new Date(Number.NaN) }),
      ),
    ).toThrow(InboxMessageError);
    expect(() =>
      InboxMessage.rehydrate({
        ...createInboxProps(),
        processedAt: new Date('2026-03-01T09:59:59.000Z'),
      }),
    ).toThrow(InboxMessageError);
  });

  it('enforces varchar(255) limits for Inbox identifiers', () => {
    const maximumLengthIdentifier = 'a'.repeat(255);
    const tooLongIdentifier = 'a'.repeat(256);

    expect(() =>
      InboxMessage.receive(
        createInboxProps({
          consumerName: maximumLengthIdentifier,
          messageId: maximumLengthIdentifier,
        }),
      ),
    ).not.toThrow();

    for (const field of ['consumerName', 'messageId'] as const) {
      expect(() =>
        InboxMessage.receive(createInboxProps({ [field]: tooLongIdentifier })),
      ).toThrow(InboxMessageError);
    }
  });
});
