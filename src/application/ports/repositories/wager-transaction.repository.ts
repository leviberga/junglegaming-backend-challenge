import type { WagerTransaction } from '../../../domain/wager-transaction/wager-transaction';
import type { WagerTransactionKind } from '../../../domain/wager-transaction/wager-transaction-kind';
import type { EventContext } from '../../../domain/messaging/events/event-context';
import type { PendingReferenceContextRepository } from './pending-reference-context.repository';

export interface WagerTransactionRepository extends PendingReferenceContextRepository {
  findById(id: string): Promise<WagerTransaction | null>;

  findWalletIdById(id: string): Promise<string | null>;

  findByIdForUpdate(id: string): Promise<WagerTransaction | null>;

  createPendingReferenceJob(id: string): Promise<void>;

  removePendingReferenceJob(id: string): Promise<void>;

  isPendingReferenceJobExpired(id: string): Promise<boolean>;

  hasConsistentPendingReferenceEvent(
    transaction: WagerTransaction,
    context: EventContext,
  ): Promise<boolean>;

  findByProviderIdAndExternalTransactionId(
    providerId: string,
    externalTransactionId: string,
  ): Promise<WagerTransaction | null>;

  findByProviderIdAndIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
  ): Promise<WagerTransaction | null>;

  reserveIdempotencyKey(
    providerId: string,
    idempotencyKey: string,
    transactionId: string,
  ): Promise<boolean>;

  hasProcessedReversal(
    referenceTransactionId: string,
    kinds: readonly WagerTransactionKind[],
  ): Promise<boolean>;

  save(transaction: WagerTransaction): Promise<void>;
}
