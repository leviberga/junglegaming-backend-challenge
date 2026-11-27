import type { WalletLedgerEntry } from '../../../domain/wallet/wallet-ledger-entry';

export interface WalletLedgerRepository {
  findByWalletId(walletId: string): Promise<WalletLedgerEntry[]>;

  save(entry: WalletLedgerEntry): Promise<void>;
}
