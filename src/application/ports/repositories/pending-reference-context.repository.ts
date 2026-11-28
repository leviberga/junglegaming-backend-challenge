import type { EventContext } from '../../../domain/messaging/events/event-context';

export interface PendingReferenceContextRepository {
  savePendingReferenceContext(
    transactionId: string,
    context: EventContext,
  ): Promise<void>;

  findPendingReferenceContext(
    transactionId: string,
  ): Promise<EventContext | null>;
}
