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
    let outboxPersistenceAttempted = false;
    const persistEvent: PersistEvent = async (event, aggregateType) => {
      outboxPersistenceAttempted = true;
      await persistIntegrationEvent(
        this.outboxRepository,
        event,
        aggregateType,
      );
    };

    try {
      return await this.transactionManager.runInTransaction(async () => {
        const existing = await this.findExistingTransaction(transaction);

        if (existing) {
          return this.toReplayResult(existing);
        }

        const wallet = await this.walletRepository.findByIdForUpdate(
          transaction.walletId,
        );

        if (!wallet) {
          throw new WalletNotFoundError(transaction.walletId);
        }

        const existingAfterLock =
          await this.findExistingTransaction(transaction);

        if (existingAfterLock) {
          return this.toReplayResult(existingAfterLock);
        }

        return this.processNewTransaction(
          transaction,
          wallet,
          eventContext,
          persistEvent,
        );
      });
    } catch (error) {
      if (
        !(error instanceof UniqueConstraintViolationException) ||
        outboxPersistenceAttempted
      ) {
        throw error;
      }

      return this.transactionManager.runInTransaction(async () => {
        const existing = await this.findExistingTransaction(transaction);

        if (!existing) {
          throw error;
        }

        return this.toReplayResult(existing);
      });
    }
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
      if (existing.idempotencyKey === transaction.idempotencyKey) {
        throw new IdempotencyConflictError();
      }

      throw new ExternalTransactionConflictError();
    }

    return existing;
  }

  private async processNewTransaction(
    transaction: WagerTransaction,
    wallet: Wallet,
    context: EventContext,
    persistEvent: PersistEvent,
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
      transaction.setResultBalanceSnapshot(wallet.balance);
      transaction.markPendingReference();
      await this.transactionRepository.save(transaction);
      await this.transactionManager.flush();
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
      transaction.setResultBalanceSnapshot(wallet.balance);
      transaction.markProcessed(processedAt);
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

    transaction.setResultBalanceSnapshot(wallet.balance);
    transaction.markProcessed(processedAt, reference?.id);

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
      const referencesInWallet =
        await this.transactionRepository.findByWalletIdAndExternalTransactionId(
          wallet.id,
          referenceExternalId,
        );
      const referenceFromAnotherProvider = referencesInWallet.some(
        (candidate) =>
          candidate.providerId !== transaction.providerId &&
          candidate.playerId === transaction.playerId &&
          candidate.roundId === transaction.roundId &&
          candidate.money.currency === transaction.money.currency,
      );

      if (referenceFromAnotherProvider) {
        return {
          kind: 'rejected',
          failureCode: WagerTransactionFailureCode.REFERENCE_CONTEXT_MISMATCH,
        };
      }

      return transaction.requiresReference()
        ? { kind: 'pending' }
        : {
            kind: 'rejected',
            failureCode: WagerTransactionFailureCode.INVALID_REFERENCE,
          };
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
    transaction.setResultBalanceSnapshot(wallet.balance);
    transaction.reject(failureCode);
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
