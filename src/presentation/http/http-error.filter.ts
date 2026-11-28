import {
  ArgumentsHost,
  BadRequestException,
  Catch,
  ConsoleLogger,
  ExceptionFilter,
  HttpException,
  Optional,
} from '@nestjs/common';
import {
  ConnectionException,
  DeadlockException,
  LockWaitTimeoutException,
  UniqueConstraintViolationException,
} from '@mikro-orm/core';
import type { Response } from 'express';

import { WalletAlreadyExistsError } from '../../application/errors/wallet-already-exists.error';
import { DomainError } from '../../domain/shared/errors/domain.error';
import { MetricsService } from '../../observability/metrics.service';

export function invalidRequest(code: string, message: string): never {
  throw new BadRequestException({ code, message });
}

@Catch()
export class HttpErrorFilter implements ExceptionFilter {
  constructor(@Optional() private readonly metrics?: MetricsService) {}
  private readonly logger = new ConsoleLogger({
    context: HttpErrorFilter.name,
    json: true,
  });

  catch(error: unknown, host: ArgumentsHost): void {
    this.metrics?.error(error);
    const response = host.switchToHttp().getResponse<Response>();
    if (error instanceof HttpException) {
      response.status(error.getStatus()).json(error.getResponse());
      return;
    }
    if (
      error instanceof WalletAlreadyExistsError ||
      (error instanceof UniqueConstraintViolationException &&
        'constraint' in error &&
        error.constraint === 'uq_wallets_player_currency')
    ) {
      response.status(409).json({
        code: 'INVALID_WALLET',
        message: 'A wallet already exists for this player and currency',
      });
      return;
    }
    if (error instanceof DomainError) {
      if (error.code === 'WALLET_NOT_FOUND') {
        response.status(404).json({ code: error.code, message: error.message });
        return;
      }
      if (
        error.code === 'IDEMPOTENCY_CONFLICT' ||
        error.code === 'EXTERNAL_TRANSACTION_CONFLICT'
      ) {
        response.status(409).json({ code: error.code, message: error.message });
        return;
      }
      if (
        [
          'INVALID_WALLET',
          'INVALID_MONEY',
          'MONEY_OVERFLOW',
          'CURRENCY_MISMATCH',
          'INVALID_WAGER_TRANSACTION',
          'INVALID_WAGER_TRANSACTION_INPUT',
        ].includes(error.code)
      ) {
        response.status(400).json({ code: error.code, message: error.message });
        return;
      }
    }
    this.logger.error({
      event: 'http.request.failed',
      errorType: error instanceof Error ? error.name : 'unknown',
    });
    if (
      error instanceof ConnectionException ||
      error instanceof DeadlockException ||
      error instanceof LockWaitTimeoutException
    ) {
      response.status(503).json({
        code: 'INFRASTRUCTURE_UNAVAILABLE',
        message: 'Service temporarily unavailable',
      });
      return;
    }
    response.status(500).json({
      code: 'INTERNAL_ERROR',
      message: 'An internal error occurred',
    });
  }
}
