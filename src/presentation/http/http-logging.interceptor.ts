import {
  CallHandler,
  ConsoleLogger,
  ExecutionContext,
  Injectable,
  NestInterceptor,
} from '@nestjs/common';
import type { Request } from 'express';
import { tap } from 'rxjs';
import { correlationIdFor } from './correlation';

@Injectable()
export class HttpLoggingInterceptor implements NestInterceptor {
  private readonly logger = new ConsoleLogger({
    context: HttpLoggingInterceptor.name,
    json: true,
  });

  intercept(context: ExecutionContext, next: CallHandler) {
    if (context.getType() !== 'http') return next.handle();
    const request = context.switchToHttp().getRequest<Request>();
    const correlationId = correlationIdFor(request);
    const body: unknown = request.body;
    const identifiers: Record<string, string> = {};
    for (const key of ['walletId', 'transactionId', 'providerId'] as const) {
      const value: unknown =
        request.params[key] ?? (isRecord(body) ? body[key] : undefined);
      if (typeof value === 'string' && value.length <= 255)
        identifiers[key] = value;
    }

    function isRecord(value: unknown): value is Record<string, unknown> {
      return (
        value !== null && typeof value === 'object' && !Array.isArray(value)
      );
    }
    return next.handle().pipe(
      tap({
        next: () =>
          this.logger.log({
            event: 'http.request.completed',
            correlationId,
            method: request.method,
            ...identifiers,
          }),
        error: (error: unknown) =>
          this.logger.warn({
            event: 'http.request.failed',
            correlationId,
            method: request.method,
            ...identifiers,
            errorType: error instanceof Error ? error.name : 'unknown',
          }),
      }),
    );
  }
}
