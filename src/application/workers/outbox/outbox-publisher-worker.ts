import { ConsoleLogger, Inject, Injectable, Optional } from '@nestjs/common';

import { INTEGRATION_EVENT_PUBLISHER } from '../../ports/messaging/integration-event-publisher';
import type { IntegrationEventPublisher } from '../../ports/messaging/integration-event-publisher';
import { OUTBOX_REPOSITORY } from '../../ports/repositories/repository.tokens';
import type { OutboxRepository } from '../../ports/repositories/outbox.repository';
import type { OutboxMessage } from '../../../domain/messaging/outbox-message';
import type {
  JsonObject,
  JsonValue,
} from '../../../domain/messaging/json-object';
import {
  OUTBOX_WORKER_CLOCK,
  OUTBOX_WORKER_OPTIONS,
} from './outbox-worker.options';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from './outbox-worker.options';
import { MetricsService } from '../../../observability/metrics.service';

export interface OutboxWorkerRunResult {
  claimed: number;
  published: number;
  confirmed: number;
  publicationFailures: number;
  retryScheduled: number;
  staleConfirmations: number;
  staleRetries: number;
  confirmationErrors: number;
  retryErrors: number;
  invalidClaims: number;
  durationMs: number;
}

type LogLevel = 'debug' | 'log' | 'warn' | 'error';

@Injectable()
export class OutboxPublisherWorker {
  private readonly logger = new ConsoleLogger({
    context: OutboxPublisherWorker.name,
    json: true,
  });
  private activeRun?: Promise<OutboxWorkerRunResult>;
  private activePublishAbortController?: AbortController;
  private acceptingRuns = true;

  constructor(
    @Inject(OUTBOX_REPOSITORY)
    private readonly outboxRepository: OutboxRepository,
    @Inject(INTEGRATION_EVENT_PUBLISHER)
    private readonly publisher: IntegrationEventPublisher,
    @Inject(OUTBOX_WORKER_OPTIONS)
    private readonly options: OutboxWorkerOptions,
    @Inject(OUTBOX_WORKER_CLOCK)
    private readonly clock: OutboxWorkerClock,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  runOnce(): Promise<OutboxWorkerRunResult> {
    if (!this.acceptingRuns) {
      return Promise.reject(new Error('Outbox worker is shutting down'));
    }

    if (this.activeRun) {
      return this.activeRun;
    }

    const run = this.executeOnce();
    this.activeRun = run;
    void run.then(
      () => this.clearActiveRun(run),
      () => this.clearActiveRun(run),
    );

    return run;
  }

  async stopAndWait(): Promise<void> {
    this.acceptingRuns = false;
    this.activePublishAbortController?.abort(
      new Error('Outbox worker shutdown requested'),
    );

    if (this.activeRun) {
      await this.activeRun.catch(() => undefined);
    }
  }

  private async executeOnce(): Promise<OutboxWorkerRunResult> {
    const startedAt = performance.now();
    const result: OutboxWorkerRunResult = {
      claimed: 0,
      published: 0,
      confirmed: 0,
      publicationFailures: 0,
      retryScheduled: 0,
      staleConfirmations: 0,
      staleRetries: 0,
      confirmationErrors: 0,
      retryErrors: 0,
      invalidClaims: 0,
      durationMs: 0,
    };
    let claimFailed = false;

    this.writeLog('debug', {
      event: 'outbox.cycle.started',
      batchSize: this.options.batchSize,
    });

    try {
      let messages: OutboxMessage[];
      try {
        messages = await this.outboxRepository.claimDue(
          this.options.batchSize,
          this.options.leaseDurationMs,
        );
      } catch (error) {
        this.metrics?.error(error);
        claimFailed = true;
        this.writeLog('error', {
          event: 'outbox.claim.failed',
          errorType: error instanceof Error ? error.name : 'unknown',
        });
        throw error;
      }

      result.claimed = messages.length;

      for (const message of messages) {
        if (!this.acceptingRuns) {
          break;
        }
        await this.publishOne(message, result);
      }

      return result;
    } finally {
      result.durationMs = Math.max(
        0,
        Math.round(performance.now() - startedAt),
      );

      const hasFailures =
        claimFailed ||
        result.publicationFailures > 0 ||
        result.staleConfirmations > 0 ||
        result.staleRetries > 0 ||
        result.confirmationErrors > 0 ||
        result.retryErrors > 0 ||
        result.invalidClaims > 0;
      this.writeLog(result.claimed === 0 && !hasFailures ? 'debug' : 'log', {
        event: 'outbox.cycle.finished',
        ...result,
        claimFailed,
      });
    }
  }

  private async publishOne(
    message: OutboxMessage,
    result: OutboxWorkerRunResult,
  ): Promise<void> {
    const leaseToken = message.leaseToken;
    if (!leaseToken) {
      result.invalidClaims += 1;
      this.writeLog('error', {
        event: 'outbox.claim.invalid',
        ...messageContext(message),
        reason: 'Missing lease token',
      });
      return;
    }

    const abortController = new AbortController();
    this.activePublishAbortController = abortController;

    try {
      await this.publisher.publish(message, { signal: abortController.signal });
      result.published += 1;
    } catch (error) {
      result.publicationFailures += 1;
      const errorDescription = describeError(error);
      this.writeLog('warn', {
        event: 'outbox.publish.failed',
        ...messageContext(message),
        errorType: error instanceof Error ? error.name : 'unknown',
      });

      try {
        const scheduled = await this.outboxRepository.scheduleRetry(
          message.id,
          leaseToken,
          this.clock.now(),
          errorDescription,
          this.options.maxBackoffMs,
        );

        if (scheduled) {
          this.metrics?.retry();
          result.retryScheduled += 1;
          this.writeLog('debug', {
            event: 'outbox.retry.scheduled',
            ...messageContext(message),
          });
        } else {
          result.staleRetries += 1;
          this.writeLog('warn', {
            event: 'outbox.retry.lease_stale',
            ...messageContext(message),
          });
        }
      } catch (retryError) {
        this.metrics?.error(retryError);
        result.retryErrors += 1;
        this.writeLog('error', {
          event: 'outbox.retry.failed',
          ...messageContext(message),
          errorType: retryError instanceof Error ? retryError.name : 'unknown',
        });
      }

      return;
    } finally {
      if (this.activePublishAbortController === abortController) {
        this.activePublishAbortController = undefined;
      }
    }

    try {
      const confirmed = await this.outboxRepository.markPublished(
        message.id,
        leaseToken,
        this.clock.now(),
      );

      if (confirmed) {
        result.confirmed += 1;
        this.writeLog('debug', {
          event: 'outbox.message.confirmed',
          ...messageContext(message),
        });
      } else {
        result.staleConfirmations += 1;
        this.writeLog('warn', {
          event: 'outbox.confirmation.lease_stale',
          ...messageContext(message),
        });
      }
    } catch (error) {
      this.metrics?.error(error);
      result.confirmationErrors += 1;
      this.writeLog('error', {
        event: 'outbox.confirmation.failed',
        ...messageContext(message),
        errorType: error instanceof Error ? error.name : 'unknown',
      });
    }
  }

  private clearActiveRun(run: Promise<OutboxWorkerRunResult>): void {
    if (this.activeRun === run) {
      this.activeRun = undefined;
    }
  }

  private writeLog(level: LogLevel, details: Record<string, unknown>): void {
    const message = {
      component: 'outbox-publisher-worker',
      ...details,
    };

    switch (level) {
      case 'debug':
        this.logger.debug(message);
        return;
      case 'log':
        this.logger.log(message);
        return;
      case 'warn':
        this.logger.warn(message);
        return;
      case 'error':
        this.logger.error(message);
    }
  }
}

function messageContext(message: OutboxMessage): Record<string, string> {
  const data = message.payload.data;
  const identifiers: Record<string, string> = {};
  if (isJsonObject(data)) {
    for (const key of ['walletId', 'providerId', 'transactionId'] as const) {
      if (key in data && typeof data[key] === 'string')
        identifiers[key] = data[key];
    }
  }
  return {
    eventId: message.eventId,
    eventType: message.eventType,
    aggregateId: message.aggregateId,
    ...(message.correlationId ? { correlationId: message.correlationId } : {}),
    ...(message.causationId ? { messageId: message.causationId } : {}),
    ...(message.aggregateType === 'WagerTransaction'
      ? { transactionId: message.aggregateId }
      : {}),
    ...identifiers,
  };
}

function isJsonObject(value: JsonValue | undefined): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function describeError(error: unknown): string {
  const description =
    error instanceof Error ? `${error.name}: ${error.message}` : String(error);

  return description || 'Unknown error';
}
