import { DomainError } from '../../domain/shared/errors/domain.error';

export class ExternalTransactionConflictError extends DomainError {
  constructor() {
    super(
      'External transaction ID was already used with a different payload',
      'EXTERNAL_TRANSACTION_CONFLICT',
    );
  }
}
