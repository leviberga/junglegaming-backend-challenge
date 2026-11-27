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

  private constructor(
    public readonly id: string,
    public readonly consumerName: string,
    public readonly messageId: string,
    public readonly payloadHash: string,
    payload: unknown,
    receivedAt: Date,
    processedAt?: Date,
  ) {
    this.payloadSnapshot = snapshotJsonObject(payload);
    this.receivedTimestamp = receivedAt.getTime();
    this.processedTimestamp = processedAt?.getTime();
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
