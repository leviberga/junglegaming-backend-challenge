import { DomainError } from '../../shared/errors/domain.error';
import type { EventContext } from './event-context';

export interface IntegrationEventProps<T extends object> {
  eventId: string;
  aggregateId: string;
  correlationId: string;
  causationId?: string;
  occurredAt: Date;
  data: T;
}

export interface IntegrationEventEnvelope<T extends object> {
  eventId: string;
  eventType: string;
  aggregateId: string;
  correlationId: string;
  causationId?: string;
  occurredAt: string;
  version: number;
  data: T;
}

export abstract class IntegrationEvent<T extends object> {
  abstract readonly eventType: string;
  abstract readonly version: number;

  readonly eventId: string;
  readonly aggregateId: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly data: Readonly<T>;
  private readonly occurredTimestamp: number;

  protected constructor(props: IntegrationEventProps<T>) {
    if (
      !props.eventId?.trim() ||
      !props.aggregateId?.trim() ||
      !props.correlationId?.trim()
    ) {
      throw new DomainError(
        'Integration event identifiers must not be empty',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    if (props.causationId !== undefined && !props.causationId.trim()) {
      throw new DomainError(
        'Integration event causationId must not be empty',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    if (
      !(props.occurredAt instanceof Date) ||
      Number.isNaN(props.occurredAt.getTime())
    ) {
      throw new DomainError(
        'Integration event occurredAt must be a valid date',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    this.eventId = props.eventId;
    this.aggregateId = props.aggregateId;
    this.correlationId = props.correlationId;
    this.causationId = props.causationId;
    this.occurredTimestamp = props.occurredAt.getTime();
    this.data = Object.freeze({ ...props.data });
  }

  get occurredAt(): Date {
    return new Date(this.occurredTimestamp);
  }

  toJSON(): IntegrationEventEnvelope<T> {
    return {
      eventId: this.eventId,
      eventType: this.eventType,
      aggregateId: this.aggregateId,
      correlationId: this.correlationId,
      ...(this.causationId === undefined
        ? {}
        : { causationId: this.causationId }),
      occurredAt: this.occurredAt.toISOString(),
      version: this.version,
      data: this.data,
    };
  }
}

export function eventContextProps(context: EventContext): {
  correlationId: string;
  causationId?: string;
} {
  return {
    correlationId: context.correlationId,
    causationId: context.causationId,
  };
}
