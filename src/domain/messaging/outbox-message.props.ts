import type { JsonObject } from './json-object';

export interface OutboxMessageProps {
  id: string;
  eventId: string;
  eventType: string;
  eventVersion: number;
  aggregateType: string;
  aggregateId: string;
  payload: JsonObject;
  correlationId?: string;
  causationId?: string;
  occurredAt: Date;
  createdAt: Date;
  attempts?: number;
  nextAttemptAt?: Date;
  publishedAt?: Date;
  leaseToken?: string;
  leaseUntil?: Date;
  lastError?: string;
}
