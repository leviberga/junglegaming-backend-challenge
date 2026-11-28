import {
  Body,
  Controller,
  ConsoleLogger,
  Get,
  Inject,
  NotFoundException,
  Param,
  Post,
  Optional,
  Req,
  Res,
  UseFilters,
} from '@nestjs/common';
import type { Request, Response } from 'express';

import { WAGER_TRANSACTION_REPOSITORY } from '../../application/ports/repositories/repository.tokens';
import type { WagerTransactionRepository } from '../../application/ports/repositories/wager-transaction.repository';
import { ProcessWagerTransactionUseCase } from '../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import type { ProcessWagerTransactionInput } from '../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.input';
import { WagerTransactionStatus } from '../../domain/wager-transaction/wager-transaction-status';
import type { WagerTransaction } from '../../domain/wager-transaction/wager-transaction';
import { HttpErrorFilter, invalidRequest } from './http-error.filter';
import { validateUuid } from './wallet.controller';
import { validateHttpMoney } from './validate-money';
import { MetricsService } from '../../observability/metrics.service';
import { createEventContext } from '../../application/events/create-event-context';
import { correlationIdFor } from './correlation';

@Controller()
@UseFilters(HttpErrorFilter)
export class WagerTransactionController {
  private readonly logger = new ConsoleLogger({
    context: WagerTransactionController.name,
    json: true,
  });

  constructor(
    private readonly process: ProcessWagerTransactionUseCase,
    @Inject(WAGER_TRANSACTION_REPOSITORY)
    private readonly transactions: WagerTransactionRepository,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  @Post('wagering/transactions')
  async submit(
    @Body() body: Omit<ProcessWagerTransactionInput, 'idempotencyKey'>,
    @Req() request: Request,
    @Res({ passthrough: true }) response: Response,
  ) {
    const headers = request.rawHeaders.filter(
      (_, index) =>
        index % 2 === 0 &&
        request.rawHeaders[index]?.toLowerCase() === 'idempotency-key',
    );
    const idempotencyKey = request.headers['idempotency-key'];
    if (
      headers.length !== 1 ||
      typeof idempotencyKey !== 'string' ||
      !idempotencyKey.trim() ||
      idempotencyKey !== idempotencyKey.trim() ||
      Array.from(idempotencyKey).length > 255
    ) {
      return invalidRequest(
        'INVALID_IDEMPOTENCY_KEY',
        'A valid Idempotency-Key header is required',
      );
    }
    if (!body || typeof body !== 'object' || Array.isArray(body)) {
      return invalidRequest(
        'INVALID_WAGER_TRANSACTION_INPUT',
        'Transaction input must be an object',
      );
    }
    validateHttpMoney(body.money);
    for (const field of [
      'providerId',
      'externalTransactionId',
      'roundId',
      'gameId',
      'referenceExternalTransactionId',
    ] as const) {
      const value = body[field];
      if (
        value !== undefined &&
        typeof value === 'string' &&
        Array.from(value).length > 255
      ) {
        return invalidRequest(
          'INVALID_WAGER_TRANSACTION_INPUT',
          `${field} exceeds 255 characters`,
        );
      }
    }
    const context = createEventContext({
      correlationId: correlationIdFor(request),
    });
    const started = performance.now();
    let result;
    try {
      result = await this.process.execute({ ...body, idempotencyKey }, context);
      this.metrics?.transaction(result.status, result.idempotentReplay);
      this.logger.log({
        event: 'http.wager.completed',
        correlationId: context.correlationId,
        transactionId: result.transactionId,
        walletId: body.walletId,
        providerId: body.providerId,
        status: result.status,
        idempotentReplay: result.idempotentReplay,
      });
    } catch (error) {
      this.logger.warn({
        event: 'http.wager.failed',
        correlationId: context.correlationId,
        ...(typeof body.walletId === 'string'
          ? { walletId: body.walletId }
          : {}),
        ...(typeof body.providerId === 'string'
          ? { providerId: body.providerId }
          : {}),
        errorType: error instanceof Error ? error.name : 'unknown',
      });
      throw error;
    } finally {
      this.metrics?.duration(performance.now() - started);
    }
    response.status(
      result.status === WagerTransactionStatus.REJECTED
        ? 422
        : result.status === WagerTransactionStatus.PENDING ||
            result.status === WagerTransactionStatus.PENDING_REFERENCE
          ? 202
          : result.status === WagerTransactionStatus.FAILED
            ? 500
            : 200,
    );
    return {
      transactionId: result.transactionId,
      status: result.status,
      balance: result.balance.toJSON(),
      idempotentReplay: result.idempotentReplay,
      ...(result.failureCode ? { failureCode: result.failureCode } : {}),
    };
  }

  @Get('wagering/transactions/:transactionId')
  async byId(@Param('transactionId') transactionId: string) {
    const transaction = await this.transactions.findById(
      validateUuid(transactionId),
    );
    if (!transaction) {
      return invalidNotFound();
    }
    return serializeTransaction(transaction);
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  async byProvider(
    @Param('providerId') providerId: string,
    @Param('externalTransactionId') externalTransactionId: string,
  ) {
    if (
      !providerId.trim() ||
      !externalTransactionId.trim() ||
      Array.from(providerId).length > 255 ||
      Array.from(externalTransactionId).length > 255
    ) {
      return invalidRequest(
        'INVALID_TRANSACTION_ID',
        'Invalid provider or external transaction ID',
      );
    }
    const transaction =
      await this.transactions.findByProviderIdAndExternalTransactionId(
        providerId,
        externalTransactionId,
      );
    if (!transaction) return invalidNotFound();
    return serializeTransaction(transaction);
  }
}

function invalidNotFound(): never {
  throw new NotFoundException({
    code: 'WAGER_TRANSACTION_NOT_FOUND',
    message: 'Transaction not found',
  });
}

function serializeTransaction(transaction: WagerTransaction) {
  return {
    transactionId: transaction.id,
    providerId: transaction.providerId,
    externalTransactionId: transaction.externalTransactionId,
    walletId: transaction.walletId,
    playerId: transaction.playerId,
    roundId: transaction.roundId,
    gameId: transaction.gameId,
    kind: transaction.kind,
    status: transaction.status,
    money: transaction.money.toJSON(),
    balance: transaction.resultBalance?.toJSON() ?? null,
    referenceExternalTransactionId:
      transaction.referenceExternalTransactionId ?? null,
    referenceTransactionId: transaction.referenceTransactionId ?? null,
    failureCode: transaction.failureCode ?? null,
    createdAt: transaction.createdAt.toISOString(),
    processedAt: transaction.processedAt?.toISOString() ?? null,
  };
}
