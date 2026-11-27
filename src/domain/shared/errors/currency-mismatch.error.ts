import { DomainError } from './domain.error';

export class CurrencyMismatchError extends DomainError {
    constructor(message: string) {
        super(message, 'CURRENCY_MISMATCH');
    }
}