import { DomainError } from '../shared/errors/domain.error';

export class InboxMessageError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_INBOX_MESSAGE');
  }
}
