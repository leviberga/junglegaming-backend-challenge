import type { JsonObject } from './json-object';

export interface InboxMessageProps {
  id: string;
  consumerName: string;
  messageId: string;
  payloadHash: string;
  payload: JsonObject;
  receivedAt: Date;
  processedAt?: Date;
  status?: 'pending' | 'processing' | 'processed';
  processingToken?: string;
  leaseUntil?: Date;
  receiveCount?: number;
  nextAttemptAt?: Date;
  lastError?: string;
}

export interface ReceiveInboxMessageProps extends Omit<
  InboxMessageProps,
  'processedAt'
> {}
