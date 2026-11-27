import { DomainError } from '../shared/errors/domain.error';

export class InvalidTransactionStateError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_TRANSACTION_STATE');
  }
}
