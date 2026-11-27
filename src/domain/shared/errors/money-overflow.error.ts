import { DomainError } from './domain.error';

export class MoneyOverflowError extends DomainError {
    constructor(message: string) {
        super(message, 'MONEY_OVERFLOW');
    }
}