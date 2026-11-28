import { createHash } from 'node:crypto';

import { WagerTransactionKind } from '../../../domain/wager-transaction/wager-transaction-kind';
import type { ProcessWagerTransactionInput } from '../../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.input';
import type { JsonObject } from '../../../domain/messaging/json-object';

export class MalformedWagerTransactionMessageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'MalformedWagerTransactionMessageError';
  }
}

export interface WagerTransactionSqsEnvelope {
  messageId: string;
  type: 'WagerTransactionRequested';
  occurredAt: string;
  data: {
    providerId: string;
    externalTransactionId: string;
    idempotencyKey: string;
    playerId: string;
    walletId: string;
    roundId: string;
    gameId: string;
    kind: WagerTransactionKind;
    money: { amount: string; currency: string };
    referenceExternalTransactionId?: string;
  };
}

export function parseWagerTransactionSqsBody(body: string): {
  envelope: WagerTransactionSqsEnvelope;
  payload: JsonObject;
  payloadHash: string;
  command: ProcessWagerTransactionInput;
} {
  let decoded: unknown;
  try {
    decoded = JSON.parse(body);
  } catch (error) {
    throw new MalformedWagerTransactionMessageError(
      `Invalid JSON: ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  if (!isPlainObject(decoded)) {
    throw new MalformedWagerTransactionMessageError(
      'SQS message body must be a JSON object',
    );
  }

  const messageId = requiredString(decoded.messageId, 'messageId');
  if (Array.from(messageId).length > 255) {
    throw new MalformedWagerTransactionMessageError(
      'messageId must not exceed 255 characters',
    );
  }
  const type = decoded.type;
  if (type !== 'WagerTransactionRequested') {
    throw new MalformedWagerTransactionMessageError(
      'type must be WagerTransactionRequested',
    );
  }

  const occurredAt = requiredString(decoded.occurredAt, 'occurredAt');
  if (!isValidIsoTimestamp(occurredAt)) {
    throw new MalformedWagerTransactionMessageError(
      'occurredAt must be an ISO-8601 timestamp',
    );
  }
  if (!isPlainObject(decoded.data)) {
    throw new MalformedWagerTransactionMessageError(
      'data must be a JSON object',
    );
  }

  const data = decoded.data;
  const kind = requiredString(data.kind, 'data.kind');
  if (
    !Object.values(WagerTransactionKind).includes(kind as WagerTransactionKind)
  ) {
    throw new MalformedWagerTransactionMessageError(
      'data.kind is not supported',
    );
  }
  if (kind === WagerTransactionKind.OPENING) {
    throw new MalformedWagerTransactionMessageError(
      'OPENING is not supported for external processing',
    );
  }

  if (!isPlainObject(data.money)) {
    throw new MalformedWagerTransactionMessageError(
      'data.money must be a JSON object',
    );
  }
  const amount = requiredString(data.money.amount, 'data.money.amount');
  const currency = requiredString(data.money.currency, 'data.money.currency');

  const referenceExternalTransactionId =
    data.referenceExternalTransactionId === undefined
      ? undefined
      : requiredString(
          data.referenceExternalTransactionId,
          'data.referenceExternalTransactionId',
        );

  const envelope: WagerTransactionSqsEnvelope = {
    messageId,
    type,
    occurredAt,
    data: {
      providerId: requiredString(data.providerId, 'data.providerId'),
      externalTransactionId: requiredString(
        data.externalTransactionId,
        'data.externalTransactionId',
      ),
      idempotencyKey: requiredString(
        data.idempotencyKey,
        'data.idempotencyKey',
      ),
      playerId: requiredString(data.playerId, 'data.playerId'),
      walletId: requiredString(data.walletId, 'data.walletId'),
      roundId: requiredString(data.roundId, 'data.roundId'),
      gameId: requiredString(data.gameId, 'data.gameId'),
      kind: kind as WagerTransactionKind,
      money: { amount, currency },
      ...(referenceExternalTransactionId
        ? { referenceExternalTransactionId }
        : {}),
    },
  };

  const payload = snapshotJsonObject(decoded);
  const payloadHash = createHash('sha256')
    .update(stableJsonStringify(payload))
    .digest('hex');

  return {
    envelope,
    payload,
    payloadHash,
    command: {
      providerId: envelope.data.providerId,
      externalTransactionId: envelope.data.externalTransactionId,
      idempotencyKey: envelope.data.idempotencyKey,
      walletId: envelope.data.walletId,
      playerId: envelope.data.playerId,
      roundId: envelope.data.roundId,
      gameId: envelope.data.gameId,
      kind: envelope.data.kind,
      money: envelope.data.money,
      ...(referenceExternalTransactionId
        ? { referenceExternalTransactionId }
        : {}),
    },
  };
}

function isValidIsoTimestamp(value: string): boolean {
  const match =
    /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(?:Z|([+-])(\d{2}):(\d{2}))$/.exec(
      value,
    );
  if (!match) return false;
  const [, year, month, day, hour, minute, second, , offsetHour, offsetMinute] =
    match;
  const y = Number(year);
  const m = Number(month);
  const d = Number(day);
  const calendar = new Date(0);
  calendar.setUTCFullYear(y, m - 1, d);
  return (
    m >= 1 &&
    m <= 12 &&
    d >= 1 &&
    calendar.getUTCFullYear() === y &&
    calendar.getUTCMonth() === m - 1 &&
    calendar.getUTCDate() === d &&
    Number(hour) <= 23 &&
    Number(minute) <= 59 &&
    Number(second) <= 59 &&
    (offsetHour === undefined ||
      (Number(offsetMinute) <= 59 &&
        (Number(offsetHour) < 14 ||
          (Number(offsetHour) === 14 && Number(offsetMinute) === 0)))) &&
    !Number.isNaN(Date.parse(value))
  );
}

export function stableJsonStringify(value: unknown): string {
  return JSON.stringify(sortJsonValue(value));
}

function sortJsonValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(sortJsonValue);
  }
  if (isPlainObject(value)) {
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, sortJsonValue(value[key])]),
    );
  }
  return value;
}

function snapshotJsonObject(value: unknown): JsonObject {
  if (!isPlainObject(value)) {
    throw new MalformedWagerTransactionMessageError(
      'SQS message body must be a JSON object',
    );
  }
  return JSON.parse(JSON.stringify(value)) as JsonObject;
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new MalformedWagerTransactionMessageError(
      `${field} must be a non-empty string`,
    );
  }
  return value;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}
