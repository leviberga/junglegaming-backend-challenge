import { DomainError } from '../shared/errors/domain.error';

export class OutboxMessageError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_OUTBOX_MESSAGE');
  }
}
