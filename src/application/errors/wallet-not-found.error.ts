import { DomainError } from '../../domain/shared/errors/domain.error';

export class WalletNotFoundError extends DomainError {
  constructor(walletId: string) {
    super(`Wallet ${walletId} was not found`, 'WALLET_NOT_FOUND');
  }
}
