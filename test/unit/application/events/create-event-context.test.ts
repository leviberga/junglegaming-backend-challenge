import { describe, expect, it } from 'bun:test';

import { createEventContext } from '../../../../src/application/events/create-event-context';

describe('createEventContext', () => {
  it('generates a valid UUID correlation ID when none is provided', () => {
    const context = createEventContext();

    expect(context.correlationId).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
    );
    expect(context.causationId).toBeUndefined();
  });
});
