import { describe, expect, it } from 'bun:test';
import { WagerTransactionKind } from '../../../../src/domain/wager-transaction/wager-transaction-kind';

import {
  MalformedWagerTransactionMessageError,
  parseWagerTransactionSqsBody,
  stableJsonStringify,
} from '../../../../src/infrastructure/messaging/sqs/wager-transaction-sqs-message';

describe('WagerTransactionRequested SQS envelope', () => {
  it('maps the challenge envelope to ProcessWagerTransactionInput', () => {
    const parsed = parseWagerTransactionSqsBody(
      JSON.stringify(validEnvelope()),
    );

    expect(parsed.envelope.messageId).toBe('msg-123');
    expect(parsed.command).toEqual({
      providerId: 'provider-a',
      externalTransactionId: 'transaction-123',
      idempotencyKey: 'provider-a:transaction-123',
      walletId: '0192f291-27dd-7d3f-8071-5f8685deef37',
      playerId: '0192f28f-5ddd-7d58-bdb2-814ad6a0f4a1',
      roundId: 'round-987',
      gameId: 'fortune-chimp',
      kind: WagerTransactionKind.BET,
      money: { amount: '25.00', currency: 'BRL' },
    });
    expect(parsed.payloadHash).toMatch(/^[a-f0-9]{64}$/);
  });

  it('rejects malformed JSON', () => {
    expect(() => parseWagerTransactionSqsBody('{')).toThrow(
      MalformedWagerTransactionMessageError,
    );
  });

  it('accepts at most 255 PostgreSQL characters in messageId', () => {
    expect(() =>
      parseWagerTransactionSqsBody(
        JSON.stringify({ ...validEnvelope(), messageId: '😀'.repeat(255) }),
      ),
    ).not.toThrow();
    expect(() =>
      parseWagerTransactionSqsBody(
        JSON.stringify({ ...validEnvelope(), messageId: '😀'.repeat(256) }),
      ),
    ).toThrow(MalformedWagerTransactionMessageError);
  });

  it('rejects unsupported types and kinds', () => {
    expect(() =>
      parseWagerTransactionSqsBody(
        JSON.stringify({ ...validEnvelope(), type: 'OtherEvent' }),
      ),
    ).toThrow(MalformedWagerTransactionMessageError);

    expect(() =>
      parseWagerTransactionSqsBody(
        JSON.stringify({
          ...validEnvelope(),
          data: { ...validEnvelope().data, kind: 'OPENING' },
        }),
      ),
    ).toThrow(MalformedWagerTransactionMessageError);
  });

  it('accepts ISO timestamps with an explicit timezone and rejects invalid dates', () => {
    for (const occurredAt of [
      '2024-02-29T23:59:59Z',
      '2026-07-29T12:00:00.123-03:00',
      '2026-07-29T12:00:00.1234Z',
      '2026-07-29T12:00:00+14:00',
      '2026-07-29T12:00:00-14:00',
      '2026-07-29T12:00:00+13:59',
    ]) {
      expect(() =>
        parseWagerTransactionSqsBody(
          JSON.stringify({ ...validEnvelope(), occurredAt }),
        ),
      ).not.toThrow();
    }
    for (const occurredAt of [
      '2025-02-29T12:00:00Z',
      '2026-04-31T12:00:00Z',
      '2026-13-01T12:00:00Z',
      '2026-01-01T24:00:00Z',
      '2026-01-01T12:60:00Z',
      '2026-01-01T12:00:00+25:00',
      '2026-01-01T12:00:00+14:01',
      '2026-01-01T12:00:00-14:01',
      '2026-01-01T12:00:00+15:00',
      '2026-01-01T12:00:00-15:00',
      '2026-01-01T12:00:00+13:60',
      '2026-07-29',
      'July 29, 2026',
      '2026-07-29 12:00:00Z',
      '2026-07-29T12:00:00',
    ]) {
      expect(() =>
        parseWagerTransactionSqsBody(
          JSON.stringify({ ...validEnvelope(), occurredAt }),
        ),
      ).toThrow(MalformedWagerTransactionMessageError);
    }
  });

  it('produces the same hash for identical payload objects with different key order', () => {
    const first = parseWagerTransactionSqsBody(JSON.stringify(validEnvelope()));
    const envelope = validEnvelope();
    const reordered = {
      data: {
        money: {
          currency: envelope.data.money.currency,
          amount: envelope.data.money.amount,
        },
        kind: envelope.data.kind,
        gameId: envelope.data.gameId,
        roundId: envelope.data.roundId,
        walletId: envelope.data.walletId,
        playerId: envelope.data.playerId,
        idempotencyKey: envelope.data.idempotencyKey,
        externalTransactionId: envelope.data.externalTransactionId,
        providerId: envelope.data.providerId,
      },
      occurredAt: envelope.occurredAt,
      type: envelope.type,
      messageId: envelope.messageId,
    };
    const second = parseWagerTransactionSqsBody(JSON.stringify(reordered));

    expect(second.payloadHash).toBe(first.payloadHash);
  });

  it('preserves __proto__ recursively and includes its value in the payload hash', () => {
    const first = JSON.parse(
      '{"__proto__":{"value":1},"nested":{"z":0,"__proto__":{"b":2,"a":1},"array":[{"__proto__":"x","v":1}]},"extra":true}',
    ) as Record<string, unknown>;
    const reordered = JSON.parse(
      '{"extra":true,"nested":{"array":[{"v":1,"__proto__":"x"}],"__proto__":{"a":1,"b":2},"z":0},"__proto__":{"value":1}}',
    ) as Record<string, unknown>;
    const changedRoot = JSON.parse(
      '{"__proto__":{"value":2},"nested":{"z":0,"__proto__":{"b":2,"a":1},"array":[{"__proto__":"x","v":1}]},"extra":true}',
    ) as Record<string, unknown>;
    const changedNested = JSON.parse(
      '{"__proto__":{"value":1},"nested":{"z":0,"__proto__":{"b":3,"a":1},"array":[{"__proto__":"x","v":1}]},"extra":true}',
    ) as Record<string, unknown>;
    const hash = (extra: Record<string, unknown>) =>
      parseWagerTransactionSqsBody(
        JSON.stringify({ ...validEnvelope(), ...extra }),
      ).payloadHash;

    expect(stableJsonStringify(first)).toBe(stableJsonStringify(reordered));
    expect(JSON.parse(stableJsonStringify(first))).toEqual(first);
    expect(hash(first)).toBe(hash(reordered));
    expect(hash(first)).not.toBe(hash(changedRoot));
    expect(hash(first)).not.toBe(hash(changedNested));
    expect(Object.getPrototypeOf(first)).toBe(Object.prototype);
    expect(Object.hasOwn(first, '__proto__')).toBe(true);
  });
});

function validEnvelope() {
  return {
    messageId: 'msg-123',
    type: 'WagerTransactionRequested',
    occurredAt: '2026-07-29T15:00:00.000Z',
    data: {
      providerId: 'provider-a',
      externalTransactionId: 'transaction-123',
      idempotencyKey: 'provider-a:transaction-123',
      playerId: '0192f28f-5ddd-7d58-bdb2-814ad6a0f4a1',
      walletId: '0192f291-27dd-7d3f-8071-5f8685deef37',
      roundId: 'round-987',
      gameId: 'fortune-chimp',
      kind: 'BET',
      money: { amount: '25.00', currency: 'BRL' },
    },
  };
}
