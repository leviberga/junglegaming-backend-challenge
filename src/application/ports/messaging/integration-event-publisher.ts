import type { OutboxMessage } from '../../../domain/messaging/outbox-message';

export const INTEGRATION_EVENT_PUBLISHER = Symbol(
  'INTEGRATION_EVENT_PUBLISHER',
);

export interface IntegrationEventPublishOptions {
  signal?: AbortSignal;
}

export interface IntegrationEventPublisher {
  publish(
    message: OutboxMessage,
    options?: IntegrationEventPublishOptions,
  ): Promise<void>;
}
