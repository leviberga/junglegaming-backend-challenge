import type { Money } from '../shared/value-objects/money';

export interface WalletProps {
  id: string;
  playerId: string;
  balance: Money;
  version: number;
  createdAt: Date;
  updatedAt: Date;
}
