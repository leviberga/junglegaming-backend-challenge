import {
  Body,
  Controller,
  ConsoleLogger,
  Get,
  HttpCode,
  Inject,
  Param,
  Post,
  Optional,
  Req,
  Query,
  UseFilters,
} from '@nestjs/common';

import { WALLET_REPOSITORY } from '../../application/ports/repositories/repository.tokens';
import type { WalletRepository } from '../../application/ports/repositories/wallet.repository';
import { WalletNotFoundError } from '../../application/errors/wallet-not-found.error';
import { OpenWalletUseCase } from '../../application/use-cases/wallet/open-wallet/open-wallet.use-case';
import type { OpenWalletInput } from '../../application/use-cases/wallet/open-wallet/open-wallet.input';
import { ReconcileWalletUseCase } from '../../application/use-cases/wallet/reconcile-wallet.use-case';
import { MikroOrmLedgerPageRepository } from '../../infrastructure/persistence/mikro-orm/repositories/mikro-orm-ledger-page.repository';
import { HttpErrorFilter, invalidRequest } from './http-error.filter';
import { validateHttpMoney } from './validate-money';
import { correlationIdFor } from './correlation';
import { createEventContext } from '../../application/events/create-event-context';
import type { Request } from 'express';
import { MetricsService } from '../../observability/metrics.service';

const UUID_PATTERN = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const TIMESTAMP_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/;

@Controller('wallets')
@UseFilters(HttpErrorFilter)
export class WalletController {
  private readonly logger = new ConsoleLogger({
    context: WalletController.name,
    json: true,
  });
  constructor(
    private readonly openWallet: OpenWalletUseCase,
    private readonly reconcileWallet: ReconcileWalletUseCase,
    private readonly pages: MikroOrmLedgerPageRepository,
    @Inject(WALLET_REPOSITORY) private readonly wallets: WalletRepository,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  @Post()
  async open(@Body() input: OpenWalletInput, @Req() request: Request) {
    validateHttpMoney(input?.initialBalance);
    const context = createEventContext({
      correlationId: correlationIdFor(request),
    });
    const wallet = await this.openWallet.execute(input, context);
    if (wallet.balance.isPositive())
      this.metrics?.transaction('PROCESSED', false);
    this.logger.log({
      event: 'http.wallet.opened',
      correlationId: context.correlationId,
      walletId: wallet.id,
    });
    return {
      id: wallet.id,
      playerId: wallet.playerId,
      balance: wallet.balance.toJSON(),
      version: wallet.version,
    };
  }

  @Get(':walletId')
  async get(@Param('walletId') walletId: string) {
    const id = validateUuid(walletId);
    const wallet = await this.wallets.findById(id);
    if (!wallet) throw new WalletNotFoundError(id);
    return {
      id: wallet.id,
      playerId: wallet.playerId,
      balance: wallet.balance.toJSON(),
      version: wallet.version,
    };
  }

  @Get(':walletId/ledger')
  async ledger(
    @Param('walletId') walletId: string,
    @Query('cursor') cursor: unknown,
    @Query('limit') limit: unknown,
  ) {
    const id = validateUuid(walletId);
    const pageSize = parseLimit(limit);
    const position = parseCursor(cursor, id);
    if (!(await this.wallets.findById(id))) throw new WalletNotFoundError(id);
    const page = await this.pages.findPage(id, pageSize, position);
    return {
      items: page.items,
      nextCursor: page.next
        ? Buffer.from(JSON.stringify({ walletId: id, ...page.next })).toString(
            'base64url',
          )
        : null,
    };
  }

  @Post(':walletId/reconciliation')
  @HttpCode(200)
  async reconcile(
    @Param('walletId') walletId: string,
    @Req() request: Request,
  ) {
    return this.reconcileWallet.execute(
      validateUuid(walletId),
      correlationIdFor(request),
    );
  }
}

export function validateUuid(value: string): string {
  if (typeof value !== 'string' || !UUID_PATTERN.test(value)) {
    return invalidRequest('INVALID_ID', 'A valid UUID is required');
  }
  return value.toLowerCase();
}

function parseLimit(value: unknown): number {
  if (value === undefined) return 50;
  if (typeof value !== 'string' || !/^[1-9]\d*$/.test(value)) {
    return invalidRequest(
      'INVALID_LIMIT',
      'Limit must be an integer from 1 to 100',
    );
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed > 100) {
    return invalidRequest(
      'INVALID_LIMIT',
      'Limit must be an integer from 1 to 100',
    );
  }
  return parsed;
}

function parseCursor(value: unknown, walletId: string) {
  if (value === undefined) return undefined;
  if (
    typeof value !== 'string' ||
    value.length > 1024 ||
    !/^[A-Za-z0-9_-]+$/.test(value)
  ) {
    return invalidRequest('INVALID_CURSOR', 'Invalid ledger cursor');
  }
  let decoded: unknown;
  try {
    const buffer = Buffer.from(value, 'base64url');
    if (buffer.toString('base64url') !== value) {
      return invalidRequest('INVALID_CURSOR', 'Invalid ledger cursor');
    }
    decoded = JSON.parse(buffer.toString('utf8')) as unknown;
  } catch {
    return invalidRequest('INVALID_CURSOR', 'Invalid ledger cursor');
  }
  if (
    !decoded ||
    typeof decoded !== 'object' ||
    !('walletId' in decoded) ||
    decoded.walletId !== walletId ||
    !('id' in decoded) ||
    typeof decoded.id !== 'string' ||
    !UUID_PATTERN.test(decoded.id) ||
    !('createdAt' in decoded) ||
    typeof decoded.createdAt !== 'string' ||
    !TIMESTAMP_PATTERN.test(decoded.createdAt)
  ) {
    return invalidRequest('INVALID_CURSOR', 'Invalid ledger cursor');
  }
  const date = new Date(decoded.createdAt);
  if (
    Number.isNaN(date.getTime()) ||
    date.toISOString().slice(0, 19) !== decoded.createdAt.slice(0, 19)
  ) {
    return invalidRequest('INVALID_CURSOR', 'Invalid ledger cursor');
  }
  return { id: decoded.id, createdAt: decoded.createdAt };
}
