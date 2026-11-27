import { InvalidWalletError } from '../shared/errors/invalid-wallet.error';
import type { Money } from '../shared/value-objects/money';
import type { WalletLedgerDirection } from './wallet-ledger-direction';
import type { WalletLedgerEntryProps } from './wallet-ledger-entry-props';
import { CurrencyMismatchError } from '../shared/errors/currency-mismatch.error';

export class WalletLedgerEntry {
  private constructor(
    public readonly id: string,
    public readonly walletId: string,
    public readonly transactionId: string,
    public readonly direction: WalletLedgerDirection,
    public readonly money: Money,
    public readonly balanceBefore: Money,
    public readonly balanceAfter: Money,
    private readonly timestamp: number,
  ) {}

  static create(props: WalletLedgerEntryProps): WalletLedgerEntry {
    const {
      id,
      walletId,
      transactionId,
      direction,
      money,
      balanceBefore,
      balanceAfter,
      createdAt,
    } = props;

    if (!id?.trim() || !walletId?.trim() || !transactionId?.trim()) {
      throw new InvalidWalletError(
        'Ledger entry identifiers must not be empty',
      );
    }

    if (direction !== 'CREDIT' && direction !== 'DEBIT') {
      throw new InvalidWalletError('Ledger direction must be CREDIT or DEBIT');
    }

    if (!(createdAt instanceof Date) || Number.isNaN(createdAt.getTime())) {
      throw new InvalidWalletError('Invalid ledger entry date');
    }

    if (
      money.currency !== balanceBefore.currency ||
      money.currency !== balanceAfter.currency
    ) {
      throw new CurrencyMismatchError(
        'Ledger entry values must use the same currency',
      );
    }

    if (!money.isPositive()) {
      throw new InvalidWalletError(
        'Ledger entry amount must be greater than zero',
      );
    }

    if (balanceBefore.isNegative() || balanceAfter.isNegative()) {
      throw new InvalidWalletError('Ledger entry balances cannot be negative');
    }

    const expectedBalance =
      direction === 'CREDIT'
        ? balanceBefore.add(money)
        : balanceBefore.subtract(money);

    if (!expectedBalance.equals(balanceAfter)) {
      throw new InvalidWalletError(
        'Ledger entry balances do not match the transaction',
      );
    }

    return new WalletLedgerEntry(
      id,
      walletId,
      transactionId,
      direction,
      money,
      balanceBefore,
      balanceAfter,
      createdAt.getTime(),
    );
  }

  static rehydrate(props: WalletLedgerEntryProps): WalletLedgerEntry {
    return new WalletLedgerEntry(
      props.id,
      props.walletId,
      props.transactionId,
      props.direction,
      props.money,
      props.balanceBefore,
      props.balanceAfter,
      props.createdAt.getTime(),
    );
  }

  get createdAt(): Date {
    return new Date(this.timestamp);
  }

  isBalanced(): boolean {
    if (this.direction !== 'CREDIT' && this.direction !== 'DEBIT') {
      return false;
    }

    if (
      this.money.currency !== this.balanceBefore.currency ||
      this.money.currency !== this.balanceAfter.currency
    ) {
      return false;
    }

    if (
      !this.money.isPositive() ||
      this.balanceBefore.isNegative() ||
      this.balanceAfter.isNegative()
    ) {
      return false;
    }

    try {
      const expectedBalance =
        this.direction === 'CREDIT'
          ? this.balanceBefore.add(this.money)
          : this.balanceBefore.subtract(this.money);

      return expectedBalance.equals(this.balanceAfter);
    } catch {
      return false;
    }
  }
}
