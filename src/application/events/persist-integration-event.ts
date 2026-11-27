import { randomUUID } from 'node:crypto';

import type { OutboxRepository } from '../ports/repositories/outbox.repository';
import { OutboxMessage } from '../../domain/messaging/outbox-message';
import { snapshotJsonObject } from '../../domain/messaging/json-object';
import type { IntegrationEvent } from '../../domain/messaging/events/integration-event';

export async function persistIntegrationEvent<T extends object>(
  repository: OutboxRepository,
  event: IntegrationEvent<T>,
  aggregateType: string,
): Promise<void> {
  const occurredAt = event.occurredAt;

  await repository.save(
    OutboxMessage.enqueue({
      id: randomUUID(),
      eventId: event.eventId,
      eventType: event.eventType,
      eventVersion: event.version,
      aggregateType,
      aggregateId: event.aggregateId,
      payload: snapshotJsonObject(event.toJSON()),
      correlationId: event.correlationId,
      causationId: event.causationId,
      occurredAt,
      createdAt: new Date(),
    }),
  );
}
