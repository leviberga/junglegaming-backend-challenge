import { createHash, randomUUID } from 'node:crypto';
import { Inject, Injectable } from '@nestjs/common';

import type { OpenWalletInput } from './open-wallet.input';

import { Money } from '../../../../domain/shared/value-objects/money';
import { InvalidWalletError } from '../../../../domain/shared/errors/invalid-wallet.error';
import { WalletAlreadyExistsError } from '../../../errors/wallet-already-exists.error';
import { Wallet } from '../../../../domain/wallet/wallet';
import { WagerTransaction } from '../../../../domain/wager-transaction/wager-transaction';
import { WagerTransactionKind } from '../../../../domain/wager-transaction/wager-transaction-kind';
import { WagerTransactionProcessed } from '../../../../domain/messaging/events/wager-transaction-processed.event';
import { WalletBalanceChanged } from '../../../../domain/messaging/events/wallet-balance-changed.event';
import type { EventContext } from '../../../../domain/messaging/events/event-context';

import { createEventContext } from '../../../events/create-event-context';
import { persistIntegrationEvent } from '../../../events/persist-integration-event';
import type { WalletRepository } from '../../../ports/repositories/wallet.repository';
import type { WalletLedgerRepository } from '../../../ports/repositories/wallet-ledger.repository';
import type { WagerTransactionRepository } from '../../../ports/repositories/wager-transaction.repository';
import type { OutboxRepository } from '../../../ports/repositories/outbox.repository';
import type { TransactionManager } from '../../../ports/transaction-manager';

import {
  OUTBOX_REPOSITORY,
  WALLET_REPOSITORY,
  WALLET_LEDGER_REPOSITORY,
  WAGER_TRANSACTION_REPOSITORY,
  TRANSACTION_MANAGER,
} from '../../../ports/repositories/repository.tokens';

const UUID_PATTERN = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

function validateInput(input: OpenWalletInput): Money {
  if (
    !input ||
    typeof input !== 'object' ||
    Array.isArray(input) ||
    typeof input.playerId !== 'string' ||
    !UUID_PATTERN.test(input.playerId)
  ) {
    throw new InvalidWalletError('Player ID must be a valid UUID');
  }

  if (
    !input.initialBalance ||
    typeof input.initialBalance !== 'object' ||
    Array.isArray(input.initialBalance)
  ) {
    throw new InvalidWalletError('An initial balance is required');
  }

  return Money.from(input.initialBalance);
}

@Injectable()
export class OpenWalletUseCase {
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
    input: OpenWalletInput,
    context?: EventContext,
  ): Promise<Wallet> {
    const initialBalance = validateInput(input);
    const eventContext = createEventContext(context);

    return this.transactionManager.runInTransaction(async () => {
      const existingWallet =
        await this.walletRepository.findByPlayerIdAndCurrency(
          input.playerId,
          initialBalance.currency,
        );

      if (existingWallet) {
        throw new WalletAlreadyExistsError();
      }

      const now = new Date();
      const walletId = randomUUID();
      const openingIds = initialBalance.isPositive()
        ? { transactionId: randomUUID(), entryId: randomUUID() }
        : undefined;

      const { wallet, openingEntry } = Wallet.open({
        id: walletId,
        playerId: input.playerId,
        initialBalance,
        at: now,
        openingTransactionId: openingIds?.transactionId,
        openingEntryId: openingIds?.entryId,
      });

      await this.walletRepository.save(wallet);

      if (openingIds) {
        await this.transactionManager.flush();

        if (!openingEntry) {
          throw new InvalidWalletError(
            'A positive opening balance must create a ledger entry',
          );
        }

        const externalTransactionId = `opening:${walletId}`;

        const payloadHash = createHash('sha256')
          .update(
            JSON.stringify({
              walletId,
              playerId: input.playerId,
              amount: initialBalance.toJSON().amount,
              currency: initialBalance.currency,
              kind: WagerTransactionKind.OPENING,
            }),
          )
          .digest('hex');

        const openingTransaction = WagerTransaction.createOpening({
          id: openingIds.transactionId,
          providerId: 'internal',
          externalTransactionId,
          idempotencyKey: externalTransactionId,
          payloadHash,
          walletId,
          playerId: input.playerId,
          roundId: walletId,
          gameId: 'wallet-opening',
          kind: WagerTransactionKind.OPENING,
          money: initialBalance,
          createdAt: now,
        });

        openingTransaction.setResultBalanceSnapshot(wallet.balance);
        openingTransaction.markProcessed(now);

        await this.transactionRepository.save(openingTransaction);
        await this.transactionManager.flush();
        await this.ledgerRepository.save(openingEntry);
        await this.transactionManager.flush();
        await persistIntegrationEvent(
          this.outboxRepository,
          WagerTransactionProcessed.from(openingTransaction, eventContext),
          'WagerTransaction',
        );
        await persistIntegrationEvent(
          this.outboxRepository,
          WalletBalanceChanged.from(wallet, openingEntry, eventContext),
          'Wallet',
        );
      }

      return wallet;
    });
  }
}
