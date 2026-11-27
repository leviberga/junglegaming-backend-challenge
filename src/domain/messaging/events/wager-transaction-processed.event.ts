import { randomUUID } from 'node:crypto';

import { DomainError } from '../../shared/errors/domain.error';
import { WagerTransactionStatus } from '../../wager-transaction/wager-transaction-status';
import type { WagerTransaction } from '../../wager-transaction/wager-transaction';
import type { EventContext } from './event-context';
import { eventContextProps, IntegrationEvent } from './integration-event';
import type { WagerTransactionEventData } from './wager-transaction-event-data';

export class WagerTransactionProcessed extends IntegrationEvent<WagerTransactionEventData> {
  readonly eventType = 'WagerTransactionProcessed';
  readonly version = 1;

  static from(
    transaction: WagerTransaction,
    context: EventContext,
  ): WagerTransactionProcessed {
    if (
      transaction.status !== WagerTransactionStatus.PROCESSED ||
      !transaction.processedAt ||
      !transaction.resultBalance
    ) {
      throw new DomainError(
        'A processed event requires a persisted processed transaction',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    return new WagerTransactionProcessed({
      eventId: randomUUID(),
      aggregateId: transaction.id,
      ...eventContextProps(context),
      occurredAt: transaction.processedAt,
      data: {
        transactionId: transaction.id,
        providerId: transaction.providerId,
        externalTransactionId: transaction.externalTransactionId,
        walletId: transaction.walletId,
        playerId: transaction.playerId,
        roundId: transaction.roundId,
        gameId: transaction.gameId,
        kind: transaction.kind,
        money: transaction.money.toJSON(),
        resultBalance: transaction.resultBalance.toJSON(),
        ...(transaction.referenceTransactionId === undefined
          ? {}
          : { referenceTransactionId: transaction.referenceTransactionId }),
      },
    });
  }
}
