import type { Money } from '../../../../domain/shared/value-objects/money';
import type { WagerTransactionStatus } from '../../../../domain/wager-transaction/wager-transaction-status';

export interface ProcessWagerTransactionResult {
  transactionId: string;
  status: WagerTransactionStatus;
  balance: Money;
  idempotentReplay: boolean;
  failureCode?: string;
}
