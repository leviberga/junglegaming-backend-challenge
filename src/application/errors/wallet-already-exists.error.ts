import { InvalidWalletError } from '../../domain/shared/errors/invalid-wallet.error';

export class WalletAlreadyExistsError extends InvalidWalletError {
  constructor() {
    super('A wallet already exists for this player and currency');
  }
}
