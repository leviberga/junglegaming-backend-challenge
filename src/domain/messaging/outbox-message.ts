import { OutboxMessageError } from './outbox-message.error';
import { snapshotJsonObject } from './json-object';
import type { JsonObject } from './json-object';
import type { OutboxMessageProps } from './outbox-message.props';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const RETRY_BASE_DELAY_MS = 1_000;
const MAX_POSTGRES_INTEGER = 2_147_483_647;
const MAX_LAST_ERROR_LENGTH = 4_096;

export class OutboxMessage {
  private readonly occurredTimestamp: number;
  private readonly createdTimestamp: number;
  private attemptCount: number;
  private nextAttemptTimestamp: number;
  private publicationTimestamp?: number;
  private leaseTokenValue?: string;
  private leaseTimestamp?: number;
  private lastErrorValue?: string;
  private readonly payloadSnapshot: JsonObject;

  private constructor(props: OutboxMessageProps) {
    this.id = props.id;
    this.eventId = props.eventId;
    this.eventType = props.eventType;
    this.eventVersion = props.eventVersion;
    this.aggregateType = props.aggregateType;
    this.aggregateId = props.aggregateId;
    this.payloadSnapshot = snapshotJsonObject(props.payload);
    this.correlationId = props.correlationId;
    this.causationId = props.causationId;
    this.occurredTimestamp = props.occurredAt.getTime();
    this.createdTimestamp = props.createdAt.getTime();
    this.attemptCount = props.attempts ?? 0;
    this.nextAttemptTimestamp =
      props.nextAttemptAt?.getTime() ?? props.createdAt.getTime();
    this.publicationTimestamp = props.publishedAt?.getTime();
    this.leaseTokenValue = props.leaseToken;
    this.leaseTimestamp = props.leaseUntil?.getTime();
    this.lastErrorValue =
      props.lastError === undefined
        ? undefined
        : truncateLastError(props.lastError);
  }

  readonly id: string;
  readonly eventId: string;
  readonly eventType: string;
  readonly eventVersion: number;
  readonly aggregateType: string;
  readonly aggregateId: string;
  readonly correlationId?: string;
  readonly causationId?: string;

  static enqueue(props: OutboxMessageProps): OutboxMessage {
    const message = new OutboxMessage({
      ...props,
      attempts: 0,
      nextAttemptAt: props.createdAt,
      publishedAt: undefined,
      leaseToken: undefined,
      leaseUntil: undefined,
      lastError: undefined,
    });

    message.validate();
    return message;
  }

  static rehydrate(props: OutboxMessageProps): OutboxMessage {
    const message = new OutboxMessage(props);
    message.validate();
    return message;
  }

  claim(leaseToken: string, leaseUntil: Date, at: Date): void {
    assertValidDate(at, 'claim');
    assertValidDate(leaseUntil, 'lease expiration');

    if (!UUID_PATTERN.test(leaseToken)) {
      throw new OutboxMessageError('Outbox lease token must be a UUID');
    }

    if (!this.isDue(at)) {
      throw new OutboxMessageError('Outbox message is not due for claim');
    }

    if (leaseUntil.getTime() <= at.getTime()) {
      throw new OutboxMessageError(
        'Outbox lease expiration must follow the claim date',
      );
    }

    this.leaseTokenValue = leaseToken;
    this.leaseTimestamp = leaseUntil.getTime();
  }

  markPublished(at: Date, leaseToken: string): void {
    assertValidDate(at, 'published');
    this.assertCurrentLease(leaseToken);

    if (this.publicationTimestamp !== undefined) {
      throw new OutboxMessageError('Outbox message has already been published');
    }

    if (at.getTime() < this.createdTimestamp) {
      throw new OutboxMessageError(
        'Outbox publication date cannot precede creation',
      );
    }

    this.publicationTimestamp = at.getTime();
    this.leaseTokenValue = undefined;
    this.leaseTimestamp = undefined;
  }

  scheduleRetry(
    at: Date,
    leaseToken: string,
    error: string,
    maxBackoffMs: number,
  ): void {
    assertValidDate(at, 'retry');
    this.assertCurrentLease(leaseToken);

    if (this.publicationTimestamp !== undefined) {
      throw new OutboxMessageError(
        'Published outbox messages cannot be retried',
      );
    }

    if (at.getTime() < this.createdTimestamp) {
      throw new OutboxMessageError('Outbox retry date cannot precede creation');
    }

    assertNonEmptyIdentifier(error, 'Outbox last error');

    if (!Number.isSafeInteger(maxBackoffMs) || maxBackoffMs < 1) {
      throw new OutboxMessageError(
        'Outbox maximum retry backoff must be a positive safe integer',
      );
    }

    const nextAttemptCount = Math.min(
      this.attemptCount + 1,
      MAX_POSTGRES_INTEGER,
    );
    const delay = Math.min(
      RETRY_BASE_DELAY_MS * 2 ** (nextAttemptCount - 1),
      maxBackoffMs,
    );
    const nextAttemptTimestamp = at.getTime() + delay;
    assertValidDate(new Date(nextAttemptTimestamp), 'next-attempt');

    this.attemptCount = nextAttemptCount;
    this.nextAttemptTimestamp = nextAttemptTimestamp;
    this.lastErrorValue = truncateLastError(error);
    this.leaseTokenValue = undefined;
    this.leaseTimestamp = undefined;
  }

  isDue(at: Date): boolean {
    assertValidDate(at, 'query');

    return (
      this.publicationTimestamp === undefined &&
      this.nextAttemptTimestamp <= at.getTime() &&
      (this.leaseTimestamp === undefined || this.leaseTimestamp <= at.getTime())
    );
  }

  get payload(): JsonObject {
    return this.payloadSnapshot;
  }

  get occurredAt(): Date {
    return new Date(this.occurredTimestamp);
  }

  get createdAt(): Date {
    return new Date(this.createdTimestamp);
  }

  get attempts(): number {
    return this.attemptCount;
  }

  get nextAttemptAt(): Date {
    return new Date(this.nextAttemptTimestamp);
  }

  get publishedAt(): Date | undefined {
    return this.publicationTimestamp === undefined
      ? undefined
      : new Date(this.publicationTimestamp);
  }

  get leaseToken(): string | undefined {
    return this.leaseTokenValue;
  }

  get leaseUntil(): Date | undefined {
    return this.leaseTimestamp === undefined
      ? undefined
      : new Date(this.leaseTimestamp);
  }

  get lastError(): string | undefined {
    return this.lastErrorValue;
  }

  private validate(): void {
    assertNonEmptyIdentifier(this.id, 'Outbox ID');
    assertVarcharIdentifier(this.eventId, 'Outbox eventId');
    assertVarcharIdentifier(this.eventType, 'Outbox eventType');
    assertVarcharIdentifier(this.aggregateType, 'Outbox aggregateType');
    assertVarcharIdentifier(this.aggregateId, 'Outbox aggregateId');

    if (!Number.isInteger(this.eventVersion) || this.eventVersion < 1) {
      throw new OutboxMessageError(
        'Outbox event version must be a positive integer',
      );
    }

    if (
      !Number.isInteger(this.attemptCount) ||
      this.attemptCount < 0 ||
      this.attemptCount > MAX_POSTGRES_INTEGER
    ) {
      throw new OutboxMessageError(
        'Outbox attempts must be a non-negative PostgreSQL integer',
      );
    }

    assertValidDate(new Date(this.occurredTimestamp), 'occurred');
    assertValidDate(new Date(this.createdTimestamp), 'created');
    assertValidDate(new Date(this.nextAttemptTimestamp), 'next-attempt');

    if (this.publicationTimestamp !== undefined) {
      assertValidDate(new Date(this.publicationTimestamp), 'published');
    }

    if (
      this.leaseTokenValue !== undefined &&
      !UUID_PATTERN.test(this.leaseTokenValue)
    ) {
      throw new OutboxMessageError('Outbox lease token must be a UUID');
    }

    if (
      (this.leaseTokenValue === undefined) !==
      (this.leaseTimestamp === undefined)
    ) {
      throw new OutboxMessageError(
        'Outbox lease token and expiration must be set together',
      );
    }

    if (this.leaseTimestamp !== undefined) {
      assertValidDate(new Date(this.leaseTimestamp), 'lease expiration');
    }

    if (
      this.publicationTimestamp !== undefined &&
      this.leaseTokenValue !== undefined
    ) {
      throw new OutboxMessageError(
        'Published outbox messages cannot retain a lease',
      );
    }

    if (this.correlationId !== undefined) {
      assertVarcharIdentifier(this.correlationId, 'Outbox correlationId');
    }

    if (this.causationId !== undefined) {
      assertVarcharIdentifier(this.causationId, 'Outbox causationId');
    }
  }

  private assertCurrentLease(leaseToken: string): void {
    if (
      typeof leaseToken !== 'string' ||
      !UUID_PATTERN.test(leaseToken) ||
      leaseToken !== this.leaseTokenValue
    ) {
      throw new OutboxMessageError(
        'Outbox lease token does not match the current claim',
      );
    }
  }
}

function assertNonEmptyIdentifier(value: string, field: string): void {
  if (typeof value !== 'string' || !value.trim()) {
    throw new OutboxMessageError(`${field} must not be empty`);
  }
}

function assertVarcharIdentifier(value: string, field: string): void {
  assertNonEmptyIdentifier(value, field);

  if (Array.from(value).length > 255) {
    throw new OutboxMessageError(`${field} must not exceed 255 characters`);
  }
}

function assertValidDate(value: Date, field: string): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new OutboxMessageError(`Outbox ${field} date is invalid`);
  }
}

function truncateLastError(error: string): string {
  let truncated = '';
  let length = 0;

  for (const character of error) {
    if (length === MAX_LAST_ERROR_LENGTH) {
      break;
    }

    truncated += character;
    length += 1;
  }

  return truncated;
}
