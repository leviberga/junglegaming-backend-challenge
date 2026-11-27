import type { WagerTransaction } from '../../../domain/wager-transaction/wager-transaction';
import type { WagerTransactionKind } from '../../../domain/wager-transaction/wager-transaction-kind';

export interface WagerTransactionRepository {
  findById(id: string): Promise<WagerTransaction | null>;

  findByProviderIdAndExternalTransactionId(
    providerId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction | null>;

  findByWalletIdAndExternalTransactionId(
    walletId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction[]>;

  findByProviderIdAndIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
  ): Promise<WagerTransaction | null>;

  hasProcessedReversal(
    referenceTransactionId: string,
    kinds: readonly WagerTransactionKind[],
  ): Promise<boolean>;

  save(transaction: WagerTransaction): Promise<void>;
}
