import type { InboxMessage } from '../../../domain/messaging/inbox-message';

export interface InboxRepository {
  findByConsumerAndMessageId(
    consumerName: string,
    messageId: string,
  ): Promise<InboxMessage | null>;
  save(message: InboxMessage): Promise<void>;
  claimProcessing(
    consumerName: string,
    messageId: string,
    payloadHash: string,
    payload: InboxMessage['payload'],
    leaseToken: string,
    leaseDurationMs: number,
  ): Promise<
    | { kind: 'claimed'; message: InboxMessage }
    | { kind: 'processed'; message: InboxMessage }
    | { kind: 'processing'; message: InboxMessage }
    | { kind: 'deferred'; delaySeconds: number }
    | { kind: 'conflict'; message: InboxMessage }
  >;
  markProcessed(
    consumerName: string,
    messageId: string,
    leaseToken: string,
  ): Promise<boolean>;
  scheduleRetry(
    consumerName: string,
    messageId: string,
    leaseToken: string,
    delaySeconds: number,
    error: string,
  ): Promise<boolean>;
}
