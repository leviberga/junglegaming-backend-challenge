import { DomainError } from '../../domain/shared/errors/domain.error';

export class InvalidWagerTransactionInputError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_WAGER_TRANSACTION_INPUT');
  }
}
