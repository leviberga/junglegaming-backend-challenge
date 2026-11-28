import { randomUUID } from 'node:crypto';
import type { Request } from 'express';

const CORRELATION_ID = Symbol('http-correlation-id');

export function correlationIdFor(request: Request): string {
  const context = request as Request & { [CORRELATION_ID]?: string };
  if (context[CORRELATION_ID]) return context[CORRELATION_ID];
  const value = request.headers['x-correlation-id'];
  const correlationId =
    typeof value === 'string' &&
    value === value.trim() &&
    value.length > 0 &&
    value.length <= 255 &&
    !Array.from(value).some((character) => {
      const code = character.charCodeAt(0);
      return code < 32 || code === 127;
    })
      ? value
      : randomUUID();
  context[CORRELATION_ID] = correlationId;
  return correlationId;
}
