
import Decimal from 'decimal.js';

import { InvalidMoneyError } from '../errors/invalid-money.error';
import { MoneyOverflowError } from '../errors/money-overflow.error';
import type { MoneyProps } from './money-props';

const PreciseDecimal = Decimal.clone({
    precision: 40,
    rounding: Decimal.ROUND_HALF_UP,
});

const MAX_AMOUNT = new PreciseDecimal('99999999999999999.99');

export class Money {
    private constructor(
        private readonly amount: Decimal,
        public readonly currency: string,
    ) {}

    static from(props: MoneyProps): Money {
        if (
            typeof props !== 'object' ||
            props === null ||
            Array.isArray(props)
        ) {
            throw new InvalidMoneyError('Money properties must be an object');
        }

        const { amount, currency } = props;

        if (typeof amount !== 'string') {
            throw new InvalidMoneyError('Amount must be a string');
        }

        if (!/^\d+(?:\.\d{1,2})?$/.test(amount)) {
            throw new InvalidMoneyError(
                'Amount must be a non-negative decimal string with at most two decimal places',
            );
        }

        if (typeof currency !== 'string' || !/^[A-Z]{3}$/.test(currency)) {
            throw new InvalidMoneyError(
                'Currency must be a three-letter uppercase code',
            );
        }

        const normalizedAmount = amount.replace(/^0+(?=\d)/, '');

        const decimalAmount = new PreciseDecimal(normalizedAmount);

        if (decimalAmount.greaterThan(MAX_AMOUNT)) {
            throw new MoneyOverflowError(
                'Amount exceeds the maximum supported value',
            );
        }

        return new Money(decimalAmount, currency);
    }

    static zero(currency: string): Money {
        return Money.from({
            amount: '0',
            currency,
        });
    }
    toString(): string {
        const { amount, currency } = this.toJSON();

        return `${amount} ${currency}`;
    }

    toJSON(): { amount: string; currency: string } {
        return {
            amount: this.amount.isZero()
                ? '0.00'
                : this.amount.toFixed(2),
            currency: this.currency,
        };
    }
}
