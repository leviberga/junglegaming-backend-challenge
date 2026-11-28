import { InboxMessagePayloadConflictError } from './inbox-message-payload-conflict.error';
import { InboxMessageError } from './inbox-message.error';
import { snapshotJsonObject } from './json-object';
import type { JsonObject } from './json-object';
import type { InboxMessageProps } from './inbox-message.props';
import type { ReceiveInboxMessageProps } from './inbox-message.props';

const PAYLOAD_HASH_PATTERN = /^[a-f0-9]{64}$/;

export class InboxMessage {
  private readonly receivedTimestamp: number;
  private processedTimestamp?: number;
  private readonly payloadSnapshot: JsonObject;
  private statusValue: 'pending' | 'processing' | 'processed';
  private processingTokenValue?: string;
  private leaseUntilTimestamp?: number;
  private receiveCountValue: number;
  private nextAttemptTimestamp: number;
  private lastErrorValue?: string;

  private constructor(
    public readonly id: string,
    public readonly consumerName: string,
    public readonly messageId: string,
    public readonly payloadHash: string,
    payload: unknown,
    receivedAt: Date,
    processedAt?: Date,
    status: 'pending' | 'processing' | 'processed' = 'pending',
    processingToken?: string,
    leaseUntil?: Date,
    receiveCount = 0,
    nextAttemptAt?: Date,
    lastError?: string,
  ) {
    this.payloadSnapshot = snapshotJsonObject(payload);
    this.receivedTimestamp = receivedAt.getTime();
    this.processedTimestamp = processedAt?.getTime();
    this.statusValue = status;
    this.processingTokenValue = processingToken;
    this.leaseUntilTimestamp = leaseUntil?.getTime();
    this.receiveCountValue = receiveCount;
    this.nextAttemptTimestamp =
      nextAttemptAt?.getTime() ?? receivedAt.getTime();
    this.lastErrorValue = lastError;
  }

  static receive(props: ReceiveInboxMessageProps): InboxMessage {
    validateInboxMessageProps(props);

    return new InboxMessage(
      props.id,
      props.consumerName,
      props.messageId,
      props.payloadHash,
      props.payload,
      props.receivedAt,
      undefined,
      props.status ?? 'pending',
      props.processingToken,
      props.leaseUntil,
      props.receiveCount ?? 0,
      props.nextAttemptAt,
      props.lastError,
    );
  }

  static rehydrate(props: InboxMessageProps): InboxMessage {
    validateInboxMessageProps(props);

    return new InboxMessage(
      props.id,
      props.consumerName,
      props.messageId,
      props.payloadHash,
      props.payload,
      props.receivedAt,
      props.processedAt,
      props.status ?? (props.processedAt ? 'processed' : 'pending'),
      props.processingToken,
      props.leaseUntil,
      props.receiveCount ?? 0,
      props.nextAttemptAt,
      props.lastError,
    );
  }

  assertPayloadHashMatches(payloadHash: string): void {
    if (this.payloadHash !== payloadHash) {
      throw new InboxMessagePayloadConflictError(
        this.consumerName,
        this.messageId,
      );
    }
  }

  markProcessed(at: Date): void {
    assertValidDate(at, 'processed');

    if (this.processedTimestamp !== undefined) {
      throw new InboxMessageError('Inbox message has already been processed');
    }

    if (at.getTime() < this.receivedTimestamp) {
      throw new InboxMessageError(
        'Inbox processing date cannot precede receipt',
      );
    }

    this.processedTimestamp = at.getTime();
    this.statusValue = 'processed';
    this.processingTokenValue = undefined;
    this.leaseUntilTimestamp = undefined;
    this.lastErrorValue = undefined;
  }

  claim(processingToken: string, leaseUntil: Date, at: Date): void {
    assertValidDate(at, 'claim');
    assertValidDate(leaseUntil, 'processing lease');
    this.statusValue = 'processing';
    this.processingTokenValue = processingToken;
    this.leaseUntilTimestamp = leaseUntil.getTime();
    this.receiveCountValue += 1;
    this.nextAttemptTimestamp = at.getTime();
  }

  scheduleRetry(at: Date, error: string, retryAt: Date): void {
    assertValidDate(at, 'retry');
    assertValidDate(retryAt, 'next attempt');
    if (!error.trim()) {
      throw new InboxMessageError('Inbox retry error must not be empty');
    }
    this.statusValue = 'pending';
    this.processingTokenValue = undefined;
    this.leaseUntilTimestamp = undefined;
    this.nextAttemptTimestamp = retryAt.getTime();
    this.lastErrorValue = error;
  }

  get payload(): JsonObject {
    return this.payloadSnapshot;
  }

  get receivedAt(): Date {
    return new Date(this.receivedTimestamp);
  }

  get processedAt(): Date | undefined {
    return this.processedTimestamp === undefined
      ? undefined
      : new Date(this.processedTimestamp);
  }

  get isProcessed(): boolean {
    return this.processedTimestamp !== undefined;
  }

  get status(): 'pending' | 'processing' | 'processed' {
    return this.statusValue;
  }

  get processingToken(): string | undefined {
    return this.processingTokenValue;
  }

  get leaseUntil(): Date | undefined {
    return this.leaseUntilTimestamp === undefined
      ? undefined
      : new Date(this.leaseUntilTimestamp);
  }

  get receiveCount(): number {
    return this.receiveCountValue;
  }

  get nextAttemptAt(): Date {
    return new Date(this.nextAttemptTimestamp);
  }

  get lastError(): string | undefined {
    return this.lastErrorValue;
  }
}

function validateInboxMessageProps(props: InboxMessageProps): void {
  assertNonEmptyIdentifier(props.id, 'Inbox ID');
  assertVarcharIdentifier(props.consumerName, 'Inbox consumerName');
  assertVarcharIdentifier(props.messageId, 'Inbox messageId');

  if (!PAYLOAD_HASH_PATTERN.test(props.payloadHash)) {
    throw new InboxMessageError(
      'Inbox payload hash must be a 64-character lowercase hexadecimal digest',
    );
  }

  assertValidDate(props.receivedAt, 'received');

  if (props.processedAt !== undefined) {
    assertValidDate(props.processedAt, 'processed');
    if (props.processedAt.getTime() < props.receivedAt.getTime()) {
      throw new InboxMessageError(
        'Inbox processing date cannot precede receipt',
      );
    }
  }
}

function assertNonEmptyIdentifier(value: string, field: string): void {
  if (typeof value !== 'string' || !value.trim()) {
    throw new InboxMessageError(`${field} must not be empty`);
  }
}

function assertVarcharIdentifier(value: string, field: string): void {
  assertNonEmptyIdentifier(value, field);

  if (Array.from(value).length > 255) {
    throw new InboxMessageError(`${field} must not exceed 255 characters`);
  }
}

function assertValidDate(value: Date, field: string): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new InboxMessageError(`Inbox ${field} date is invalid`);
  }
}
