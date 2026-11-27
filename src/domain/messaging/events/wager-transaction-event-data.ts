import type { MoneyProps } from '../../shared/value-objects/money-props';
import type { WagerTransactionKind } from '../../wager-transaction/wager-transaction-kind';

export interface WagerTransactionEventData {
  readonly transactionId: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerTransactionKind;
  readonly money: MoneyProps;
  readonly resultBalance: MoneyProps;
  readonly referenceTransactionId?: string;
}
