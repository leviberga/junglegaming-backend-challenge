import type { Money } from '../shared/value-objects/money';
import type { WalletLedgerDirection } from './wallet-ledger-direction';

export interface WalletLedgerEntryProps {
  id: string;
  walletId: string;
  transactionId: string;
  direction: WalletLedgerDirection;
  money: Money;
  balanceBefore: Money;
  balanceAfter: Money;
  createdAt: Date;
}
