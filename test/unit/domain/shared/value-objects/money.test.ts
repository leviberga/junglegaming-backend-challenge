
import { describe, it, expect } from 'bun:test';

import { Money } from '../../../../../src/domain/shared/value-objects/money';
import type { MoneyProps } from '../../../../../src/domain/shared/value-objects/money-props';
import { InvalidMoneyError } from '../../../../../src/domain/shared/errors/invalid-money.error';
import { MoneyOverflowError } from '../../../../../src/domain/shared/errors/money-overflow.error';
import { CurrencyMismatchError } from '../../../../../src/domain/shared/errors/currency-mismatch.error';

describe('Money', () => {
    describe('from', () => {
        it('should create money from an integer string', () => {
            const money = Money.from({ amount: '25', currency: 'BRL' });

            expect(money.toJSON().amount).toBe('25.00');
        });

        it('should create money from a decimal string', () => {
            const money = Money.from({ amount: '25.5', currency: 'BRL' });

            expect(money.toJSON().amount).toBe('25.50');
        });

        it('should accept an amount with two decimal places', () => {
            const money = Money.from({ amount: '25.00', currency: 'BRL' });

            expect(money.toJSON().amount).toBe('25.00');
        });

        it('should return the currency', () => {
            const money = Money.from({ amount: '25.00', currency: 'BRL' });

            expect(money.currency).toBe('BRL');
            expect(money.toJSON().currency).toBe('BRL');
        });

        it('should create money from zero', () => {
            const money = Money.from({ amount: '0', currency: 'BRL' });

            expect(money.toJSON().amount).toBe('0.00');
        });

        it('should normalize leading zeros', () => {
            const money = Money.from({
                amount: '0000000000000000000025.00',
                currency: 'BRL',
            });

            expect(money.toJSON().amount).toBe('25.00');
        });

        it('should reject negative amounts', () => {
            expect(() =>
                Money.from({ amount: '-10', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject negative zero', () => {
            expect(() =>
                Money.from({ amount: '-0.00', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject more than two decimal places', () => {
            expect(() =>
                Money.from({ amount: '1.001', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject scientific notation', () => {
            expect(() =>
                Money.from({ amount: '1e3', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject empty strings', () => {
            expect(() =>
                Money.from({ amount: '', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject amounts with leading or trailing whitespace', () => {
            for (const amount of [' 1.00', '1.00 ', '25.00\n']) {
                expect(() =>
                    Money.from({ amount, currency: 'BRL' }),
                ).toThrow(InvalidMoneyError);
            }
        });

        it('should reject invalid decimal formats', () => {
            for (const amount of ['.5', '5.', '+5.00', '1,00']) {
                expect(() =>
                    Money.from({ amount, currency: 'BRL' }),
                ).toThrow(InvalidMoneyError);
            }
        });

        it('should reject non-ASCII digits', () => {
            expect(() =>
                Money.from({ amount: '١٢.٠٠', currency: 'BRL' }),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject invalid currency codes', () => {
            for (const currency of ['brl', 'BR', 'BRLL', '', ' BRL']) {
                expect(() =>
                    Money.from({ amount: '10.00', currency }),
                ).toThrow(InvalidMoneyError);
            }
        });

        it('should reject non-string amounts at runtime', () => {
            for (const amount of [123, null, undefined, { value: '10' }]) {
                expect(() =>
                    Money.from({
                        amount,
                        currency: 'BRL',
                    } as unknown as MoneyProps),
                ).toThrow(InvalidMoneyError);
            }
        });

        it('should reject null properties', () => {
            expect(() =>
                Money.from(null as unknown as MoneyProps),
            ).toThrow(InvalidMoneyError);
        });

        it('should reject array properties', () => {
            expect(() =>
                Money.from([] as unknown as MoneyProps),
            ).toThrow(InvalidMoneyError);
        });

        it('should accept the maximum supported amount', () => {
            const money = Money.from({
                amount: '99999999999999999.99',
                currency: 'BRL',
            });

            expect(money.toJSON().amount).toBe('99999999999999999.99');
        });

        it('should reject amounts above the maximum supported value', () => {
            expect(() =>
                Money.from({
                    amount: '100000000000000000.00',
                    currency: 'BRL',
                }),
            ).toThrow(MoneyOverflowError);
        });
    });
    describe('zero', () => {
    it('should create a zero money value for the given currency', () => {
        const money = Money.zero('BRL');

        expect(money.toJSON()).toEqual({
            amount: '0.00',
            currency: 'BRL',
        });
    });

    it('should reject invalid currency codes', () => {
        expect(() => Money.zero('brl')).toThrow(InvalidMoneyError);
    });
});
    describe('toString', () => {
    it('should return the amount and currency', () => {
        const money = Money.from({
            amount: '25',
            currency: 'BRL',
        });

        expect(money.toString()).toBe('25.00 BRL');
    });

    it('should return zero with two decimal places', () => {
        const money = Money.zero('USD');

        expect(money.toString()).toBe('0.00 USD');
    });
});
    describe('add', () => {
    it('should add two money values', () => {
        const first = Money.from({ amount: '25.00', currency: 'BRL' });
        const second = Money.from({ amount: '15.00', currency: 'BRL' });

        expect(first.add(second).toJSON().amount).toBe('40.00');
    });

    it('should preserve decimal precision', () => {
        const first = Money.from({ amount: '0.10', currency: 'BRL' });
        const second = Money.from({ amount: '0.20', currency: 'BRL' });

        expect(first.add(second).toJSON().amount).toBe('0.30');
    });

    it('should correctly handle repeated additions', () => {
        let total = Money.zero('BRL');
        const cent = Money.from({ amount: '0.01', currency: 'BRL' });

        for (let i = 0; i < 1000; i++) {
            total = total.add(cent);
        }

        expect(total.toJSON().amount).toBe('10.00');
    });

    it('should reject different currencies', () => {
        const first = Money.from({ amount: '10.00', currency: 'BRL' });
        const second = Money.from({ amount: '10.00', currency: 'USD' });

        expect(() => first.add(second)).toThrow(CurrencyMismatchError);
    });

    it('should reject results above the maximum supported amount', () => {
        const first = Money.from({
            amount: '99999999999999999.99',
            currency: 'BRL',
        });
        const second = Money.from({ amount: '0.01', currency: 'BRL' });

        expect(() => first.add(second)).toThrow(MoneyOverflowError);
    });

    it('should not mutate the original operands', () => {
        const first = Money.from({ amount: '25.00', currency: 'BRL' });
        const second = Money.from({ amount: '15.00', currency: 'BRL' });

        const firstSnapshot = first.toJSON();
        const secondSnapshot = second.toJSON();

        first.add(second);

        expect(first.toJSON()).toEqual(firstSnapshot);
        expect(second.toJSON()).toEqual(secondSnapshot);
    });
});
    describe('subtract', () => {
    it('should subtract two money values', () => {
        const first = Money.from({ amount: '100.00', currency: 'BRL' });
        const second = Money.from({ amount: '30.00', currency: 'BRL' });

        expect(first.subtract(second).toJSON().amount).toBe('70.00');
    });

    it('should allow negative results', () => {
        const first = Money.from({ amount: '100.00', currency: 'BRL' });
        const second = Money.from({ amount: '150.00', currency: 'BRL' });

        const result = first.subtract(second);

        expect(result.toJSON().amount).toBe('-50.00');
        expect(result.isNegative()).toBe(true);
    });

    it('should return zero when subtracting equal values', () => {
        const money = Money.from({ amount: '100.00', currency: 'BRL' });

        expect(money.subtract(money).toJSON().amount).toBe('0.00');
    });

    it('should return the same value when subtracting zero', () => {
        const money = Money.from({ amount: '100.00', currency: 'BRL' });

        expect(money.subtract(Money.zero('BRL')).toJSON().amount)
            .toBe('100.00');
    });

    it('should preserve decimal precision', () => {
        const first = Money.from({ amount: '0.30', currency: 'BRL' });
        const second = Money.from({ amount: '0.10', currency: 'BRL' });

        expect(first.subtract(second).toJSON().amount).toBe('0.20');

        const third = Money.from({ amount: '1.00', currency: 'BRL' });
        const fourth = Money.from({ amount: '0.99', currency: 'BRL' });

        expect(third.subtract(fourth).toJSON().amount).toBe('0.01');
    });

    it('should allow subtracting from an already negative value', () => {
        const first = Money.from({ amount: '100.00', currency: 'BRL' });
        const second = Money.from({ amount: '150.00', currency: 'BRL' });
        const third = Money.from({ amount: '10.00', currency: 'BRL' });

        const result = first.subtract(second).subtract(third);

        expect(result.toJSON().amount).toBe('-60.00');
    });

    it('should reject different currencies', () => {
        const first = Money.from({ amount: '10.00', currency: 'BRL' });
        const second = Money.from({ amount: '10.00', currency: 'USD' });

        expect(() => first.subtract(second)).toThrow(CurrencyMismatchError);
    });

    it('should check currency before calculating the result', () => {
        const first = Money.from({
            amount: '99999999999999999.99',
            currency: 'BRL',
        });

        const second = Money.from({
            amount: '99999999999999999.99',
            currency: 'USD',
        });

        expect(() => first.subtract(second)).toThrow(CurrencyMismatchError);
    });

    it('should allow the negative maximum supported amount', () => {
        const zero = Money.zero('BRL');
        const maximum = Money.from({
            amount: '99999999999999999.99',
            currency: 'BRL',
        });

        expect(zero.subtract(maximum).toJSON().amount)
            .toBe('-99999999999999999.99');
    });

    it('should reject results below the negative maximum', () => {
        const zero = Money.zero('BRL');
        const maximum = Money.from({
            amount: '99999999999999999.99',
            currency: 'BRL',
        });

        const negativeMaximum = zero.subtract(maximum);
        const cent = Money.from({ amount: '0.01', currency: 'BRL' });

        expect(() => negativeMaximum.subtract(cent))
            .toThrow(MoneyOverflowError);
    });

    it('should not mutate the original operands', () => {
        const first = Money.from({ amount: '100.00', currency: 'BRL' });
        const second = Money.from({ amount: '150.00', currency: 'BRL' });

        const firstSnapshot = first.toJSON();
        const secondSnapshot = second.toJSON();

        const result = first.subtract(second);

        expect(first.toJSON()).toEqual(firstSnapshot);
        expect(second.toJSON()).toEqual(secondSnapshot);
        expect(result).not.toBe(first);
        expect(result).not.toBe(second);
    });
});

describe('negate', () => {
    it('should negate a positive value', () => {
        const money = Money.from({ amount: '25.00', currency: 'BRL' });

        expect(money.negate().toJSON().amount).toBe('-25.00');
    });

    it('should negate a negative value', () => {
        const money = Money.zero('BRL').subtract(
            Money.from({ amount: '25.00', currency: 'BRL' }),
        );

        expect(money.negate().toJSON().amount).toBe('25.00');
    });

    it('should preserve zero when negating', () => {
        const money = Money.zero('BRL');

        expect(money.negate().toJSON().amount).toBe('0.00');
    });

    it('should allow negating the negative maximum supported amount', () => {
        const maximum = Money.from({
            amount: '99999999999999999.99',
            currency: 'BRL',
        });

        const negativeMaximum = Money.zero('BRL').subtract(maximum);

        expect(negativeMaximum.negate().toJSON().amount)
            .toBe('99999999999999999.99');
    });

    it('should not mutate the original instance', () => {
        const money = Money.from({ amount: '25.00', currency: 'BRL' });
        const snapshot = money.toJSON();

        const result = money.negate();

        expect(money.toJSON()).toEqual(snapshot);
        expect(result).not.toBe(money);
    });
});
});
