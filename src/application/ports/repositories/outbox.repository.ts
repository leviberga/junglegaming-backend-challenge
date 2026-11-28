import type { OutboxMessage } from '../../../domain/messaging/outbox-message';

export interface OutboxRepository {
  findByEventId(eventId: string): Promise<OutboxMessage | null>;
  findDueUnpublished(at: Date, limit: number): Promise<OutboxMessage[]>;
  claimDue(limit: number, leaseDurationMs: number): Promise<OutboxMessage[]>;
  markPublished(id: string, leaseToken: string, at: Date): Promise<boolean>;
  scheduleRetry(
    id: string,
    leaseToken: string,
    at: Date,
    error: string,
    maxBackoffMs: number,
  ): Promise<boolean>;
  save(message: OutboxMessage): Promise<void>;
}
