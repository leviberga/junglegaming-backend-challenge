import { randomUUID } from 'node:crypto';

import { DomainError } from '../../shared/errors/domain.error';
import { WagerTransactionStatus } from '../../wager-transaction/wager-transaction-status';
import type { WagerTransaction } from '../../wager-transaction/wager-transaction';
import type { EventContext } from './event-context';
import { eventContextProps, IntegrationEvent } from './integration-event';
import type { WagerTransactionEventData } from './wager-transaction-event-data';

export interface WagerTransactionRejectedData extends WagerTransactionEventData {
  readonly failureCode: string;
}

export class WagerTransactionRejected extends IntegrationEvent<WagerTransactionRejectedData> {
  readonly eventType = 'WagerTransactionRejected';
  readonly version = 1;

  static from(
    transaction: WagerTransaction,
    context: EventContext,
    occurredAt: Date,
  ): WagerTransactionRejected {
    if (
      transaction.status !== WagerTransactionStatus.REJECTED ||
      !transaction.failureCode ||
      !transaction.resultBalance
    ) {
      throw new DomainError(
        'A rejected event requires a persisted rejected transaction',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    return new WagerTransactionRejected({
      eventId: randomUUID(),
      aggregateId: transaction.id,
      ...eventContextProps(context),
      occurredAt,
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
        failureCode: transaction.failureCode,
      },
    });
  }
}
