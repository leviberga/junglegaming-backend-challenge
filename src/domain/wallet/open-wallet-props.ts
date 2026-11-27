import type { Money } from '../shared/value-objects/money';

export interface OpenWalletProps {
  id: string;
  playerId: string;
  initialBalance: Money;
  at: Date;
  openingTransactionId?: string;
  openingEntryId?: string;
}
