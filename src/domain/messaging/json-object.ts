import { DomainError } from '../shared/errors/domain.error';

export type JsonValue =
  null | boolean | number | string | JsonObject | readonly JsonValue[];

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export function snapshotJsonObject(value: unknown): JsonObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new DomainError(
      'Message payload must be a JSON object',
      'INVALID_MESSAGE_PAYLOAD',
    );
  }

  return snapshotObject(value, new Set<object>());
}

function snapshotValue(value: unknown, ancestors: Set<object>): JsonValue {
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean'
  ) {
    return value;
  }

  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new DomainError(
        'Message payload contains a non-finite number',
        'INVALID_MESSAGE_PAYLOAD',
      );
    }

    return value;
  }

  if (typeof value !== 'object') {
    throw new DomainError(
      'Message payload contains a non-JSON value',
      'INVALID_MESSAGE_PAYLOAD',
    );
  }

  if (ancestors.has(value)) {
    throw new DomainError(
      'Message payload must not contain circular references',
      'INVALID_MESSAGE_PAYLOAD',
    );
  }

  ancestors.add(value);

  try {
    if (Array.isArray(value)) {
      const result: JsonValue[] = [];

      for (let index = 0; index < value.length; index += 1) {
        if (!Object.prototype.hasOwnProperty.call(value, index)) {
          throw new DomainError(
            'Message payload must not contain sparse arrays',
            'INVALID_MESSAGE_PAYLOAD',
          );
        }

        result.push(snapshotValue(value[index], ancestors));
      }

      return Object.freeze(result);
    }

    return snapshotObject(value, ancestors);
  } finally {
    ancestors.delete(value);
  }
}

function snapshotObject(value: object, ancestors: Set<object>): JsonObject {
  const prototype = Object.getPrototypeOf(value);

  if (prototype !== Object.prototype && prototype !== null) {
    throw new DomainError(
      'Message payload must contain only plain JSON objects',
      'INVALID_MESSAGE_PAYLOAD',
    );
  }

  if (Reflect.ownKeys(value).some((key) => typeof key === 'symbol')) {
    throw new DomainError(
      'Message payload must not contain symbol keys',
      'INVALID_MESSAGE_PAYLOAD',
    );
  }

  const result: Record<string, JsonValue> = Object.create(null);

  for (const [key, nestedValue] of Object.entries(value)) {
    result[key] = snapshotValue(nestedValue, ancestors);
  }

  return Object.freeze(result);
}
