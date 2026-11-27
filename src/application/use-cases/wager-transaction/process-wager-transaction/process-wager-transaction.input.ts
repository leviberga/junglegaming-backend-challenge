import type { MoneyProps } from '../../../../domain/shared/value-objects/money-props';
import type { WagerTransactionKind } from '../../../../domain/wager-transaction/wager-transaction-kind';

export interface ProcessWagerTransactionInput {
  providerId: string;
  externalTransactionId: string;
  idempotencyKey: string;
  walletId: string;
  playerId: string;
  roundId: string;
  gameId: string;
  kind: WagerTransactionKind;
  money: MoneyProps;
  referenceExternalTransactionId?: string;
}
