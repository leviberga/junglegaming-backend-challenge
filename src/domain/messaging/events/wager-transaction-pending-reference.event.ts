import { randomUUID } from 'node:crypto';

import { DomainError } from '../../shared/errors/domain.error';
import { WagerTransactionStatus } from '../../wager-transaction/wager-transaction-status';
import type { WagerTransaction } from '../../wager-transaction/wager-transaction';
import type { EventContext } from './event-context';
import { eventContextProps, IntegrationEvent } from './integration-event';
import type { WagerTransactionEventData } from './wager-transaction-event-data';

export interface WagerTransactionPendingReferenceData extends WagerTransactionEventData {
  readonly referenceExternalTransactionId: string;
}

export class WagerTransactionPendingReference extends IntegrationEvent<WagerTransactionPendingReferenceData> {
  readonly eventType = 'WagerTransactionPendingReference';
  readonly version = 1;

  static from(
    transaction: WagerTransaction,
    context: EventContext,
    occurredAt: Date,
  ): WagerTransactionPendingReference {
    if (
      transaction.status !== WagerTransactionStatus.PENDING_REFERENCE ||
      !transaction.referenceExternalTransactionId ||
      !transaction.resultBalance
    ) {
      throw new DomainError(
        'A pending-reference event requires a persisted pending transaction',
        'INVALID_INTEGRATION_EVENT',
      );
    }

    return new WagerTransactionPendingReference({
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
        referenceExternalTransactionId:
          transaction.referenceExternalTransactionId,
      },
    });
  }
}
