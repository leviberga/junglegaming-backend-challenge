import type { OutboxMessage } from '../../../domain/messaging/outbox-message';

export interface OutboxRepository {
  findByEventId(eventId: string): Promise<OutboxMessage | null>;
  findDueUnpublished(at: Date, limit: number): Promise<OutboxMessage[]>;
  save(message: OutboxMessage): Promise<void>;
}
