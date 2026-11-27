import Decimal from 'decimal.js';

import { InvalidMoneyError } from '../errors/invalid-money.error';
import { MoneyOverflowError } from '../errors/money-overflow.error';
import { CurrencyMismatchError } from '../errors/currency-mismatch.error';
import type { MoneyProps } from './money-props';

const PreciseDecimal = Decimal.clone({
  precision: 40,
  rounding: Decimal.ROUND_HALF_UP,
});

const MAX_AMOUNT = new PreciseDecimal('99999999999999999.99');
const MAX_AMOUNT_INPUT_LENGTH = 64;

export class Money {
  private constructor(
    private readonly amount: Decimal,
    public readonly currency: string,
  ) {}

  static from(props: MoneyProps): Money {
    if (typeof props !== 'object' || props === null || Array.isArray(props)) {
      throw new InvalidMoneyError('Money properties must be an object');
    }

    const { amount, currency } = props;

    if (typeof amount !== 'string') {
      throw new InvalidMoneyError('Amount must be a string');
    }

    if (
      amount.length > MAX_AMOUNT_INPUT_LENGTH ||
      !/^\d+(?:\.\d{1,2})?$/.test(amount)
    ) {
      throw new InvalidMoneyError(
        'Amount must be a non-negative decimal string with at most two decimal places',
      );
    }

    if (typeof currency !== 'string' || !/^[A-Z]{3}$/.test(currency)) {
      throw new InvalidMoneyError(
        'Currency must be a three-letter uppercase code',
      );
    }

    return Money.create(new PreciseDecimal(amount), currency);
  }

  static zero(currency: string): Money {
    return Money.from({ amount: '0', currency });
  }

  private static create(amount: Decimal, currency: string): Money {
    if (amount.abs().greaterThan(MAX_AMOUNT)) {
      throw new MoneyOverflowError(
        'Amount exceeds the maximum supported value',
      );
    }

    const normalizedAmount = amount.isZero() ? new PreciseDecimal(0) : amount;

    return new Money(normalizedAmount, currency);
  }

  private assertSameCurrency(other: Money): void {
    if (this.currency !== other.currency) {
      throw new CurrencyMismatchError(
        `Cannot operate with different currencies: ${this.currency} and ${other.currency}`,
      );
    }
  }

  add(other: Money): Money {
    this.assertSameCurrency(other);

    return Money.create(this.amount.plus(other.amount), this.currency);
  }

  subtract(other: Money): Money {
    this.assertSameCurrency(other);

    return Money.create(this.amount.minus(other.amount), this.currency);
  }

  negate(): Money {
    return Money.create(this.amount.negated(), this.currency);
  }

  isZero(): boolean {
    return this.amount.isZero();
  }

  isPositive(): boolean {
    return this.amount.isPositive() && !this.amount.isZero();
  }

  isNegative(): boolean {
    return this.amount.isNegative();
  }

  isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);

    return this.amount.lessThan(other.amount);
  }

  equals(other: Money): boolean {
    return this.currency === other.currency && this.amount.equals(other.amount);
  }

  toString(): string {
    const { amount, currency } = this.toJSON();

    return `${amount} ${currency}`;
  }

  toJSON(): MoneyProps {
    return {
      amount: this.amount.toFixed(2),
      currency: this.currency,
    };
  }
}
