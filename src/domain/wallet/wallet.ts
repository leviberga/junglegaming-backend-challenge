import { InvalidWalletError } from '../shared/errors/invalid-wallet.error';
import { Money } from '../shared/value-objects/money';
import { WalletLedgerEntry } from './wallet-ledger-entry';
import type { WalletProps } from './wallet-props';
import type { OpenWalletProps } from './open-wallet-props';
import { InsufficientFundsError } from '../shared/errors/insufficient-funds.error';
import { CurrencyMismatchError } from '../shared/errors/currency-mismatch.error';

export class Wallet {
  private constructor(
    public readonly id: string,
    public readonly playerId: string,
    private currentBalance: Money,
    private currentVersion: number,
    private readonly creationTimestamp: number,
    private modificationTimestamp: number,
  ) {}

  static open(props: OpenWalletProps): {
    wallet: Wallet;
    openingEntry: WalletLedgerEntry | null;
  } {
    const {
      id,
      playerId,
      initialBalance,
      at,
      openingTransactionId,
      openingEntryId,
    } = props;

    if (!id?.trim() || !playerId?.trim()) {
      throw new InvalidWalletError(
        'Wallet and player identifiers must not be empty',
      );
    }

    if (!(at instanceof Date) || Number.isNaN(at.getTime())) {
      throw new InvalidWalletError('Invalid wallet creation date');
    }

    if (initialBalance.isNegative()) {
      throw new InvalidWalletError('Initial wallet balance cannot be negative');
    }

    const hasTransactionId = openingTransactionId !== undefined;
    const hasEntryId = openingEntryId !== undefined;

    if (
      initialBalance.isPositive() &&
      (!hasTransactionId ||
        !hasEntryId ||
        !openingTransactionId!.trim() ||
        !openingEntryId!.trim())
    ) {
      throw new InvalidWalletError(
        'Positive initial balance requires valid opening transaction and entry identifiers',
      );
    }

    if (initialBalance.isZero() && (hasTransactionId || hasEntryId)) {
      throw new InvalidWalletError(
        'Zero initial balance cannot have opening transaction or entry identifiers',
      );
    }

    const wallet = new Wallet(
      id,
      playerId,
      initialBalance,
      1,
      at.getTime(),
      at.getTime(),
    );

    if (initialBalance.isZero()) {
      return { wallet, openingEntry: null };
    }

    const openingEntry = WalletLedgerEntry.create({
      id: openingEntryId!,
      walletId: id,
      transactionId: openingTransactionId!,
      direction: 'CREDIT',
      money: initialBalance,
      balanceBefore: Money.zero(initialBalance.currency),
      balanceAfter: initialBalance,
      createdAt: at,
    });

    return { wallet, openingEntry };
  }

  static rehydrate(props: WalletProps): Wallet {
    return new Wallet(
      props.id,
      props.playerId,
      props.balance,
      props.version,
      props.createdAt.getTime(),
      props.updatedAt.getTime(),
    );
  }

  credit(
    money: Money,
    transactionId: string,
    entryId: string,
    at: Date,
  ): WalletLedgerEntry {
    return this.move(money, transactionId, entryId, at, 'CREDIT');
  }

  debit(
    money: Money,
    transactionId: string,
    entryId: string,
    at: Date,
  ): WalletLedgerEntry {
    return this.move(money, transactionId, entryId, at, 'DEBIT');
  }

  private move(
    money: Money,
    transactionId: string,
    entryId: string,
    at: Date,
    direction: 'CREDIT' | 'DEBIT',
  ): WalletLedgerEntry {
    if (!money.isPositive()) {
      throw new InvalidWalletError(
        'Wallet movement amount must be greater than zero',
      );
    }

    if (money.currency !== this.currency) {
      throw new CurrencyMismatchError(
        `Cannot move ${money.currency} into a ${this.currency} wallet`,
      );
    }

    if (!transactionId?.trim() || !entryId?.trim()) {
      throw new InvalidWalletError(
        'Transaction and ledger entry identifiers must not be empty',
      );
    }

    if (!(at instanceof Date) || Number.isNaN(at.getTime())) {
      throw new InvalidWalletError('Invalid wallet movement date');
    }

    const newBalance =
      direction === 'CREDIT'
        ? this.currentBalance.add(money)
        : this.currentBalance.subtract(money);

    if (newBalance.isNegative()) {
      throw new InsufficientFundsError(
        'Wallet has insufficient funds for this debit',
      );
    }

    const entry = WalletLedgerEntry.create({
      id: entryId,
      walletId: this.id,
      transactionId,
      direction,
      money,
      balanceBefore: this.currentBalance,
      balanceAfter: newBalance,
      createdAt: at,
    });

    this.currentBalance = newBalance;
    this.currentVersion += 1;
    this.modificationTimestamp = at.getTime();

    return entry;
  }
  get balance(): Money {
    return this.currentBalance;
  }

  get currency(): string {
    return this.currentBalance.currency;
  }

  get version(): number {
    return this.currentVersion;
  }

  get createdAt(): Date {
    return new Date(this.creationTimestamp);
  }

  get updatedAt(): Date {
    return new Date(this.modificationTimestamp);
  }
}
