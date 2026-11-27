import { DomainError } from './domain.error';

export class InsufficientFundsError extends DomainError {
  constructor(message: string) {
    super(message, 'INSUFFICIENT_FUNDS');
  }
}
