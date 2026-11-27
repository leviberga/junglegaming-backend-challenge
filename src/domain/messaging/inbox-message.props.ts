import type { JsonObject } from './json-object';

export interface InboxMessageProps {
  id: string;
  consumerName: string;
  messageId: string;
  payloadHash: string;
  payload: JsonObject;
  receivedAt: Date;
  processedAt?: Date;
}

export interface ReceiveInboxMessageProps extends Omit<
  InboxMessageProps,
  'processedAt'
> {}
