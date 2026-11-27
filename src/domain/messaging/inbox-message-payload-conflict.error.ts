import { DomainError } from '../shared/errors/domain.error';

export class InboxMessagePayloadConflictError extends DomainError {
  constructor(consumerName: string, messageId: string) {
    super(
      `Inbox message ${messageId} for consumer ${consumerName} was reused with a different payload`,
      'INBOX_MESSAGE_PAYLOAD_CONFLICT',
    );
  }
}
