import { createHash, randomUUID } from 'node:crypto';
import { Inject, Injectable } from '@nestjs/common';
import { UniqueConstraintViolationException } from '@mikro-orm/core';

import { CurrencyMismatchError } from '../../../../domain/shared/errors/currency-mismatch.error';
import { DomainError } from '../../../../domain/shared/errors/domain.error';
import { InsufficientFundsError } from '../../../../domain/shared/errors/insufficient-funds.error';
import { Money } from '../../../../domain/shared/value-objects/money';
import { MoneyOverflowError } from '../../../../domain/shared/errors/money-overflow.error';
import { LedgerDirection } from '../../../../domain/wager-transaction/ledger-direction';
import { WagerTransactionFailureCode } from '../../../../domain/wager-transaction/wager-transaction-failure-code';
import { WagerTransactionKind } from '../../../../domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionStatus } from '../../../../domain/wager-transaction/wager-transaction-status';
import { WagerTransaction } from '../../../../domain/wager-transaction/wager-transaction';
import { WagerTransactionPendingReference } from '../../../../domain/messaging/events/wager-transaction-pending-reference.event';
import { WagerTransactionProcessed } from '../../../../domain/messaging/events/wager-transaction-processed.event';
import { WagerTransactionRejected } from '../../../../domain/messaging/events/wager-transaction-rejected.event';
import { WalletBalanceChanged } from '../../../../domain/messaging/events/wallet-balance-changed.event';
import type { EventContext } from '../../../../domain/messaging/events/event-context';
import type { IntegrationEvent } from '../../../../domain/messaging/events/integration-event';
import type { Wallet } from '../../../../domain/wallet/wallet';
import type { WalletLedgerEntry } from '../../../../domain/wallet/wallet-ledger-entry';

import { createEventContext } from '../../../events/create-event-context';
import { persistIntegrationEvent } from '../../../events/persist-integration-event';
import { ExternalTransactionConflictError } from '../../../errors/external-transaction-conflict.error';
import { IdempotencyConflictError } from '../../../errors/idempotency-conflict.error';
import { InvalidWagerTransactionInputError } from '../../../errors/invalid-wager-transaction-input.error';
import { WalletNotFoundError } from '../../../errors/wallet-not-found.error';
import {
  TRANSACTION_MANAGER,
  OUTBOX_REPOSITORY,
  WALLET_LEDGER_REPOSITORY,
  WALLET_REPOSITORY,
  WAGER_TRANSACTION_REPOSITORY,
} from '../../../ports/repositories/repository.tokens';
import type { TransactionManager } from '../../../ports/transaction-manager';
import type { OutboxRepository } from '../../../ports/repositories/outbox.repository';
import type { WalletLedgerRepository } from '../../../ports/repositories/wallet-ledger.repository';
import type { WalletRepository } from '../../../ports/repositories/wallet.repository';
import type { WagerTransactionRepository } from '../../../ports/repositories/wager-transaction.repository';

import type { ProcessWagerTransactionInput } from './process-wager-transaction.input';
import type { ProcessWagerTransactionResult } from './process-wager-transaction.result';
import type { ResumePendingReferenceResult } from './resume-pending-reference.result';

const UUID_PATTERN = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const SUPPORTED_KINDS = new Set(Object.values(WagerTransactionKind));

type PersistEvent = <T extends object>(
  event: IntegrationEvent<T>,
  aggregateType: string,
) => Promise<void>;

@Injectable()
export class ProcessWagerTransactionUseCase {
  constructor(
    @Inject(WALLET_REPOSITORY)
    private readonly walletRepository: WalletRepository,
    @Inject(WALLET_LEDGER_REPOSITORY)
    private readonly ledgerRepository: WalletLedgerRepository,
    @Inject(WAGER_TRANSACTION_REPOSITORY)
    private readonly transactionRepository: WagerTransactionRepository,
    @Inject(OUTBOX_REPOSITORY)
    private readonly outboxRepository: OutboxRepository,
    @Inject(TRANSACTION_MANAGER)
    private readonly transactionManager: TransactionManager,
  ) {}

  async execute(
    input: ProcessWagerTransactionInput,
    context?: EventContext,
  ): Promise<ProcessWagerTransactionResult> {
    const money = this.validateInput(input);
    const payloadHash = this.createPayloadHash(input, money);
    const eventContext = createEventContext(context);
    const receivedAt = new Date();
    const transaction = WagerTransaction.create({
      id: randomUUID(),
      providerId: input.providerId,
      externalTransactionId: input.externalTransactionId,
      idempotencyKey: input.idempotencyKey,
      payloadHash,
      walletId: input.walletId,
      playerId: input.playerId,
      roundId: input.roundId,
      gameId: input.gameId,
      kind: input.kind,
      money,
      referenceExternalTransactionId: input.referenceExternalTransactionId,
      createdAt: receivedAt,
    });
    let postFinancialPersistenceAttempted = false;
    const persistEvent: PersistEvent = async (event, aggregateType) => {
      postFinancialPersistenceAttempted = true;
      await persistIntegrationEvent(
        this.outboxRepository,
        event,
        aggregateType,
      );
    };
    const persistContext = async () => {
      postFinancialPersistenceAttempted = true;
      await this.transactionRepository.savePendingReferenceContext(
        transaction.id,
        eventContext,
      );
      await this.transactionRepository.createPendingReferenceJob(
        transaction.id,
      );
    };

    try {
      return await this.transactionManager.runInTransaction(async () => {
        await this.findExistingTransaction(transaction);

        const wallet = await this.walletRepository.findByIdForUpdate(
          transaction.walletId,
        );

        if (!wallet) {
          throw new WalletNotFoundError(transaction.walletId);
        }

        const existingAfterLock =
          await this.findExistingTransaction(transaction);

        if (existingAfterLock) {
          return this.reserveReplay(transaction, existingAfterLock);
        }

        return this.processTransaction(
          transaction,
          wallet,
          eventContext,
          persistEvent,
          persistContext,
        );
      });
    } catch (error) {
      if (
        !this.isWagerIdentityConflict(error) ||
        postFinancialPersistenceAttempted
      ) {
        throw error;
      }

      return this.transactionManager.runInTransaction(async () => {
        const wallet = await this.walletRepository.findByIdForUpdate(
          transaction.walletId,
        );
        if (!wallet) throw new WalletNotFoundError(transaction.walletId);
        const existing = await this.findExistingTransaction(transaction);

        if (!existing) {
          throw error;
        }

        return this.reserveReplay(transaction, existing);
      });
    }
  }

  async resumePendingReference(
    transactionId: string,
  ): Promise<ResumePendingReferenceResult> {
    if (
      typeof transactionId !== 'string' ||
      !UUID_PATTERN.test(transactionId)
    ) {
      throw new DomainError(
        'Transaction ID must be a valid UUID',
        'INVALID_TRANSACTION_ID',
      );
    }

    return this.transactionManager.runInTransactionOrJoin(async () => {
      const walletId =
        await this.transactionRepository.findWalletIdById(transactionId);
      if (!walletId) {
        throw new DomainError(
          `Wager transaction ${transactionId} was not found`,
          'WAGER_TRANSACTION_NOT_FOUND',
        );
      }
      const wallet = await this.walletRepository.findByIdForUpdate(walletId);
      if (!wallet) throw new WalletNotFoundError(walletId);
      const transaction =
        await this.transactionRepository.findByIdForUpdate(transactionId);
      if (!transaction || transaction.walletId !== walletId) {
        throw new DomainError(
          `Wager transaction ${transactionId} changed or disappeared`,
          'INVALID_TRANSACTION_STATE',
        );
      }
      if (transaction.isTerminal()) {
        await this.transactionRepository.removePendingReferenceJob(
          transactionId,
        );
        return {
          kind: 'already_terminal',
          transaction: this.toReplayResult(transaction),
        };
      }
      if (
        transaction.status !== WagerTransactionStatus.PENDING_REFERENCE ||
        !transaction.hasReferenceToResolve()
      ) {
        throw new DomainError(
          `Wager transaction ${transactionId} is not pending a reference`,
          'INVALID_TRANSACTION_STATE',
        );
      }
      const expired =
        await this.transactionRepository.isPendingReferenceJobExpired(
          transactionId,
        );
      const context =
        await this.transactionRepository.findPendingReferenceContext(
          transactionId,
        );
      if (!context) {
        throw new DomainError(
          `Pending reference context for ${transactionId} was not found`,
          'MISSING_PENDING_REFERENCE_CONTEXT',
        );
      }
      const persistEvent: PersistEvent = (event, aggregateType) =>
        persistIntegrationEvent(this.outboxRepository, event, aggregateType);
      if (
        !(await this.transactionRepository.hasConsistentPendingReferenceEvent(
          transaction,
          context,
        ))
      ) {
        throw new DomainError(
          `Pending reference event or context inconsistent for ${transactionId}`,
          'INCONSISTENT_PENDING_REFERENCE_HISTORY',
        );
      }
      const result = await this.processTransaction(
        transaction,
        wallet,
        context,
        persistEvent,
        undefined,
        expired,
      );
      if (result.status === WagerTransactionStatus.PENDING_REFERENCE) {
        return { kind: 'still_missing', transaction: result };
      }
      if (result.status === WagerTransactionStatus.PROCESSED) {
        await this.transactionRepository.removePendingReferenceJob(
          transactionId,
        );
        return { kind: 'processed', transaction: result };
      }
      if (result.status === WagerTransactionStatus.REJECTED) {
        await this.transactionRepository.removePendingReferenceJob(
          transactionId,
        );
        return { kind: 'rejected', transaction: result };
      }
      throw new DomainError(
        `Unexpected resumed status ${result.status}`,
        'INVALID_TRANSACTION_STATE',
      );
    });
  }

  private validateInput(input: ProcessWagerTransactionInput): Money {
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      throw new InvalidWagerTransactionInputError(
        'Transaction input must be an object',
      );
    }

    const requiredStrings: Array<[string, unknown]> = [
      ['providerId', input.providerId],
      ['externalTransactionId', input.externalTransactionId],
      ['idempotencyKey', input.idempotencyKey],
      ['walletId', input.walletId],
      ['playerId', input.playerId],
      ['roundId', input.roundId],
      ['gameId', input.gameId],
    ];

    for (const [field, value] of requiredStrings) {
      if (typeof value !== 'string' || !value.trim()) {
        throw new InvalidWagerTransactionInputError(
          `${field} must be a non-empty string`,
        );
      }
    }

    if (
      !UUID_PATTERN.test(input.walletId) ||
      !UUID_PATTERN.test(input.playerId)
    ) {
      throw new InvalidWagerTransactionInputError(
        'Wallet and player IDs must be valid UUIDs',
      );
    }

    if (
      !SUPPORTED_KINDS.has(input.kind) ||
      input.kind === WagerTransactionKind.OPENING
    ) {
      throw new InvalidWagerTransactionInputError(
        'Transaction kind is not supported for external processing',
      );
    }

    if (
      input.referenceExternalTransactionId !== undefined &&
      (typeof input.referenceExternalTransactionId !== 'string' ||
        !input.referenceExternalTransactionId.trim())
    ) {
      throw new InvalidWagerTransactionInputError(
        'Reference external transaction ID must be a non-empty string',
      );
    }

    if (
      !input.money ||
      typeof input.money !== 'object' ||
      Array.isArray(input.money)
    ) {
      throw new InvalidWagerTransactionInputError(
        'Transaction money must be an object',
      );
    }

    return Money.from(input.money);
  }

  private createPayloadHash(
    input: ProcessWagerTransactionInput,
    money: Money,
  ): string {
    return createHash('sha256')
      .update(
        JSON.stringify({
          amount: money.toJSON().amount,
          currency: money.currency,
          externalTransactionId: input.externalTransactionId,
          gameId: input.gameId,
          kind: input.kind,
          playerId: input.playerId,
          providerId: input.providerId,
          referenceExternalTransactionId:
            input.referenceExternalTransactionId ?? null,
          roundId: input.roundId,
          walletId: input.walletId,
        }),
      )
      .digest('hex');
  }

  private async findExistingTransaction(
    transaction: WagerTransaction,
  ): Promise<WagerTransaction | null> {
    const byIdempotencyKey =
      await this.transactionRepository.findByProviderIdAndIdempotencyKey(
        transaction.providerId,
        transaction.idempotencyKey,
      );
    const byExternalId =
      await this.transactionRepository.findByProviderIdAndExternalTransactionId(
        transaction.providerId,
        transaction.externalTransactionId,
      );

    if (
      byIdempotencyKey &&
      byExternalId &&
      byIdempotencyKey.id !== byExternalId.id
    ) {
      throw new IdempotencyConflictError();
    }

    const existing = byIdempotencyKey ?? byExternalId;

    if (!existing) {
      return null;
    }

    if (!existing.matchesPayload(transaction.payloadHash)) {
      if (byIdempotencyKey) {
        throw new IdempotencyConflictError();
      }

      throw new ExternalTransactionConflictError();
    }

    return existing;
  }

  private isWagerIdentityConflict(error: unknown): boolean {
    return (
      error instanceof UniqueConstraintViolationException &&
      'constraint' in error &&
      typeof error.constraint === 'string' &&
      [
        'pk_wager_idempotency_keys',
        'uq_wager_provider_external_transaction',
        'uq_wager_provider_idempotency_key',
      ].includes(error.constraint)
    );
  }

  private async reserveReplay(
    requested: WagerTransaction,
    existing: WagerTransaction,
  ): Promise<ProcessWagerTransactionResult> {
    const locked = await this.transactionRepository.findByIdForUpdate(
      existing.id,
    );
    if (!locked || locked.walletId !== requested.walletId) {
      throw new Error('Replay transaction changed or disappeared');
    }
    const reserved = await this.transactionRepository.reserveIdempotencyKey(
      requested.providerId,
      requested.idempotencyKey,
      locked.id,
    );
    if (!reserved) throw new IdempotencyConflictError();
    return this.toReplayResult(locked);
  }

  private async processTransaction(
    transaction: WagerTransaction,
    wallet: Wallet,
    context: EventContext,
    persistEvent: PersistEvent,
    persistContext?: () => Promise<void>,
    expireIfMissing = false,
  ): Promise<ProcessWagerTransactionResult> {
    if (wallet.playerId !== transaction.playerId) {
      return this.reject(
        transaction,
        wallet,
        WagerTransactionFailureCode.WALLET_PLAYER_MISMATCH,
        context,
        persistEvent,
      );
    }

    if (wallet.currency !== transaction.money.currency) {
      return this.reject(
        transaction,
        wallet,
        WagerTransactionFailureCode.CURRENCY_MISMATCH,
        context,
        persistEvent,
      );
    }

    const referenceResult = await this.resolveReference(transaction, wallet);

    if (referenceResult.kind === 'pending') {
      if (transaction.status === WagerTransactionStatus.PENDING_REFERENCE) {
        if (expireIfMissing) {
          return this.reject(
            transaction,
            wallet,
            WagerTransactionFailureCode.REFERENCE_NOT_FOUND_TIMEOUT,
            context,
            persistEvent,
          );
        }
        return this.toResult(transaction, false);
      }
      if (!persistContext) {
        throw new Error('Pending reference context persistence is required');
      }
      transaction.setResultBalanceSnapshot(wallet.balance);
      transaction.markPendingReference();
      await this.transactionRepository.save(transaction);
      await this.transactionManager.flush();
      await persistContext();
      await persistEvent(
        WagerTransactionPendingReference.from(transaction, context, new Date()),
        'WagerTransaction',
      );

      return this.toResult(transaction, false);
    }

    if (referenceResult.kind === 'rejected') {
      return this.reject(
        transaction,
        wallet,
        referenceResult.failureCode,
        context,
        persistEvent,
      );
    }

    const processedAt = new Date();
    const reference =
      referenceResult.kind === 'found'
        ? referenceResult.transaction
        : undefined;
    const direction = transaction.ledgerDirectionFor(reference);

    if (direction === undefined) {
      this.completeTransaction(transaction, wallet, processedAt, reference?.id);
      await this.transactionRepository.save(transaction);
      await this.transactionManager.flush();
      await persistEvent(
        WagerTransactionProcessed.from(transaction, context),
        'WagerTransaction',
      );

      return this.toResult(transaction, false);
    }

    let ledgerEntry: WalletLedgerEntry;

    try {
      ledgerEntry =
        direction === LedgerDirection.CREDIT
          ? wallet.credit(
              transaction.money,
              transaction.id,
              randomUUID(),
              processedAt,
            )
          : wallet.debit(
              transaction.money,
              transaction.id,
              randomUUID(),
              processedAt,
            );
    } catch (error) {
      if (error instanceof InsufficientFundsError) {
        const failureCode =
          transaction.kind === WagerTransactionKind.ROLLBACK
            ? WagerTransactionFailureCode.ROLLBACK_INSUFFICIENT_FUNDS
            : WagerTransactionFailureCode.INSUFFICIENT_FUNDS;

        return this.reject(
          transaction,
          wallet,
          failureCode,
          context,
          persistEvent,
        );
      }

      if (error instanceof MoneyOverflowError) {
        return this.reject(
          transaction,
          wallet,
          WagerTransactionFailureCode.MONEY_OVERFLOW,
          context,
          persistEvent,
        );
      }

      if (error instanceof CurrencyMismatchError) {
        return this.reject(
          transaction,
          wallet,
          WagerTransactionFailureCode.CURRENCY_MISMATCH,
          context,
          persistEvent,
        );
      }

      throw error;
    }

    this.completeTransaction(transaction, wallet, processedAt, reference?.id);

    await this.walletRepository.save(wallet);
    await this.transactionRepository.save(transaction);
    await this.transactionManager.flush();
    await this.ledgerRepository.save(ledgerEntry);
    await this.transactionManager.flush();
    await persistEvent(
      WagerTransactionProcessed.from(transaction, context),
      'WagerTransaction',
    );
    await persistEvent(
      WalletBalanceChanged.from(wallet, ledgerEntry, context),
      'Wallet',
    );

    return this.toResult(transaction, false);
  }

  private completeTransaction(
    transaction: WagerTransaction,
    wallet: Wallet,
    processedAt: Date,
    referenceId?: string,
  ): void {
    if (transaction.status === WagerTransactionStatus.PENDING_REFERENCE) {
      if (!referenceId)
        throw new Error('Resumed transaction requires a reference');
      transaction.completePendingReference(
        wallet.balance,
        processedAt,
        referenceId,
      );
    } else {
      transaction.setResultBalanceSnapshot(wallet.balance);
      transaction.markProcessed(processedAt, referenceId);
    }
  }

  private async resolveReference(
    transaction: WagerTransaction,
    wallet: Wallet,
  ): Promise<
    | { kind: 'found'; transaction?: WagerTransaction }
    | { kind: 'pending' }
    | {
        kind: 'rejected';
        failureCode: WagerTransactionFailureCode;
      }
  > {
    const referenceExternalId = transaction.referenceExternalTransactionId;

    if (!referenceExternalId) {
      return transaction.requiresReference()
        ? { kind: 'pending' }
        : { kind: 'found' };
    }

    const reference =
      await this.transactionRepository.findByProviderIdAndExternalTransactionId(
        transaction.providerId,
        referenceExternalId,
      );

    if (!reference) {
      return { kind: 'pending' };
    }

    if (
      reference.providerId !== transaction.providerId ||
      reference.playerId !== transaction.playerId ||
      reference.walletId !== wallet.id ||
      reference.roundId !== transaction.roundId ||
      reference.money.currency !== transaction.money.currency
    ) {
      return {
        kind: 'rejected',
        failureCode: WagerTransactionFailureCode.REFERENCE_CONTEXT_MISMATCH,
      };
    }

    if (reference.status !== WagerTransactionStatus.PROCESSED) {
      return {
        kind: 'rejected',
        failureCode: WagerTransactionFailureCode.REFERENCE_NOT_PROCESSED,
      };
    }

    const allowedReference =
      transaction.kind === WagerTransactionKind.WIN ||
      transaction.kind === WagerTransactionKind.REFUND
        ? reference.kind === WagerTransactionKind.BET
        : transaction.kind === WagerTransactionKind.ROLLBACK &&
          (reference.kind === WagerTransactionKind.BET ||
            reference.kind === WagerTransactionKind.WIN ||
            reference.kind === WagerTransactionKind.REFUND);

    if (!allowedReference) {
      return {
        kind: 'rejected',
        failureCode: WagerTransactionFailureCode.INVALID_REFERENCE,
      };
    }

    if (
      (transaction.kind === WagerTransactionKind.REFUND ||
        transaction.kind === WagerTransactionKind.ROLLBACK) &&
      !transaction.money.equals(reference.money)
    ) {
      return {
        kind: 'rejected',
        failureCode: WagerTransactionFailureCode.REFERENCE_AMOUNT_MISMATCH,
      };
    }

    if (
      transaction.kind === WagerTransactionKind.REFUND ||
      transaction.kind === WagerTransactionKind.ROLLBACK
    ) {
      const reversalKinds =
        reference.kind === WagerTransactionKind.BET
          ? [WagerTransactionKind.REFUND, WagerTransactionKind.ROLLBACK]
          : [WagerTransactionKind.ROLLBACK];
      const alreadyReversed =
        await this.transactionRepository.hasProcessedReversal(
          reference.id,
          reversalKinds,
        );

      if (alreadyReversed) {
        return {
          kind: 'rejected',
          failureCode: WagerTransactionFailureCode.REFERENCE_ALREADY_REVERSED,
        };
      }
    }

    return { kind: 'found', transaction: reference };
  }

  private async reject(
    transaction: WagerTransaction,
    wallet: Wallet,
    failureCode: WagerTransactionFailureCode,
    context: EventContext,
    persistEvent: PersistEvent,
  ): Promise<ProcessWagerTransactionResult> {
    if (transaction.status === WagerTransactionStatus.PENDING_REFERENCE) {
      transaction.rejectPendingReference(wallet.balance, failureCode);
    } else {
      transaction.setResultBalanceSnapshot(wallet.balance);
      transaction.reject(failureCode);
    }
    await this.transactionRepository.save(transaction);
    await this.transactionManager.flush();
    await persistEvent(
      WagerTransactionRejected.from(transaction, context, new Date()),
      'WagerTransaction',
    );

    return this.toResult(transaction, false);
  }

  private toReplayResult(
    transaction: WagerTransaction,
  ): ProcessWagerTransactionResult {
    return this.toResult(transaction, true);
  }

  private toResult(
    transaction: WagerTransaction,
    idempotentReplay: boolean,
  ): ProcessWagerTransactionResult {
    if (!transaction.resultBalance) {
      throw new DomainError(
        `Wager transaction ${transaction.id} has no result balance snapshot`,
        'MISSING_RESULT_BALANCE',
      );
    }

    return {
      transactionId: transaction.id,
      status: transaction.status,
      balance: transaction.resultBalance,
      idempotentReplay,
      failureCode: transaction.failureCode,
    };
  }
}
