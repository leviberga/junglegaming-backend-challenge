import { InvalidMoneyError } from '../../domain/shared/errors/invalid-money.error';

const currencies = new Set(Intl.supportedValuesOf('currency'));

export function validateHttpMoney(value: unknown): void {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new InvalidMoneyError('Money properties must be an object');
  }
  if (
    !('amount' in value) ||
    typeof value.amount !== 'string' ||
    !/^\d+\.\d{2}$/.test(value.amount)
  ) {
    throw new InvalidMoneyError(
      'Amount must be a decimal string with two decimal places',
    );
  }
  if (
    !('currency' in value) ||
    typeof value.currency !== 'string' ||
    !currencies.has(value.currency)
  ) {
    throw new InvalidMoneyError('Currency must be a supported ISO-4217 code');
  }
}
