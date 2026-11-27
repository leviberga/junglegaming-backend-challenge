import { DomainError } from './domain.error';

export class InvalidWalletError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_WALLET');
  }
}
