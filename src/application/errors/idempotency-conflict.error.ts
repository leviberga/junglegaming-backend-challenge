import { DomainError } from '../../domain/shared/errors/domain.error';

export class IdempotencyConflictError extends DomainError {
  constructor() {
    super(
      'Idempotency key was already used with a different payload',
      'IDEMPOTENCY_CONFLICT',
    );
  }
}
