import { randomUUID } from 'node:crypto';

import type { EventContext } from '../../domain/messaging/events/event-context';

export function createEventContext(
  context: Partial<EventContext> = {},
): EventContext {
  const correlationId = context.correlationId ?? randomUUID();

  if (
    typeof correlationId !== 'string' ||
    !correlationId.trim() ||
    Array.from(correlationId).length > 255
  ) {
    throw new TypeError('Event correlationId must be 1-255 characters');
  }

  if (
    context.causationId !== undefined &&
    (typeof context.causationId !== 'string' ||
      !context.causationId.trim() ||
      Array.from(context.causationId).length > 255)
  ) {
    throw new TypeError('Event causationId must be 1-255 characters');
  }

  return {
    correlationId,
    ...(context.causationId === undefined
      ? {}
      : { causationId: context.causationId }),
  };
}
