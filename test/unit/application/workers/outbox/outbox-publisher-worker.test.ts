import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'bun:test';

import type { IntegrationEventPublisher } from '../../../../../src/application/ports/messaging/integration-event-publisher';
import type { OutboxRepository } from '../../../../../src/application/ports/repositories/outbox.repository';
import { OutboxPublisherWorker } from '../../../../../src/application/workers/outbox/outbox-publisher-worker';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from '../../../../../src/application/workers/outbox/outbox-worker.options';
import type { JsonObject } from '../../../../../src/domain/messaging/json-object';
import { OutboxMessage } from '../../../../../src/domain/messaging/outbox-message';
import { SqsPublishTimeoutError } from '../../../../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
import { MetricsService } from '../../../../../src/observability/metrics.service';

const NOW = new Date('2026-11-27T18:00:00.000Z');
const DEFAULT_OPTIONS: OutboxWorkerOptions = {
  enabled: true,
  pollIntervalMs: 5_000,
  batchSize: 10,
  publishTimeoutMs: 10_000,
  leaseMarginPerMessageMs: 5_000,
  leaseDurationMs: 180_000,
  maxBackoffMs: 300_000,
  shutdownTimeoutMs: 30_000,
};

describe('OutboxPublisherWorker', () => {
  it('returns an empty result without publishing when the claim is empty', async () => {
    let publishCalls = 0;
    const worker = createWorker(createRepository(), {
      async publish() {
        publishCalls += 1;
      },
    });

    const result = await worker.runOnce();

    expect(result.claimed).toBe(0);
    expect(result.published).toBe(0);
    expect(result.confirmed).toBe(0);
    expect(publishCalls).toBe(0);
  });

  it('keeps runOnce available when automatic polling is disabled', async () => {
    let claimCalls = 0;
    const worker = createWorker(
      createRepository({
        async claimDue() {
          claimCalls += 1;
          return [];
        },
      }),
      { async publish() {} },
      { ...DEFAULT_OPTIONS, enabled: false },
    );

    await worker.runOnce();

    expect(claimCalls).toBe(1);
  });

  it('processes a claimed batch sequentially and confirms only after publish', async () => {
    const first = createClaimedMessage();
    const second = createClaimedMessage();
    const firstStarted = deferred<void>();
    const finishFirst = deferred<void>();
    const calls: string[] = [];
    const repository = createRepository({
      async claimDue(limit, leaseDurationMs) {
        expect(limit).toBe(DEFAULT_OPTIONS.batchSize);
        expect(leaseDurationMs).toBe(DEFAULT_OPTIONS.leaseDurationMs);
        return [first, second];
      },
      async markPublished(id, token, at) {
        calls.push(`mark:${id}:${token}:${at.toISOString()}`);
        return true;
      },
    });
    const worker = createWorker(repository, {
      async publish(message) {
        calls.push(`publish:start:${message.id}`);
        if (message.id === first.id) {
          firstStarted.resolve();
          await finishFirst.promise;
        }
        calls.push(`publish:end:${message.id}`);
      },
    });

    const run = worker.runOnce();
    await firstStarted.promise;
    expect(calls).toEqual([`publish:start:${first.id}`]);

    finishFirst.resolve();
    const result = await run;

    expect(calls).toEqual([
      `publish:start:${first.id}`,
      `publish:end:${first.id}`,
      `mark:${first.id}:${first.leaseToken}:${NOW.toISOString()}`,
      `publish:start:${second.id}`,
      `publish:end:${second.id}`,
      `mark:${second.id}:${second.leaseToken}:${NOW.toISOString()}`,
    ]);
    expect(result.claimed).toBe(2);
    expect(result.published).toBe(2);
    expect(result.confirmed).toBe(2);
  });

  it('schedules a failed publish with its lease and continues the batch', async () => {
    const failed = createClaimedMessage();
    const succeeded = createClaimedMessage();
    const calls: string[] = [];
    const repository = createRepository({
      async claimDue() {
        return [failed, succeeded];
      },
      async scheduleRetry(id, token, at, error, maxBackoffMs) {
        calls.push(
          `retry:${id}:${token}:${at.toISOString()}:${error}:${maxBackoffMs}`,
        );
        return true;
      },
      async markPublished(id, token) {
        calls.push(`mark:${id}:${token}`);
        return true;
      },
    });
    const metrics = new MetricsService();
    const worker = createWorker(
      repository,
      {
        async publish(message) {
          calls.push(`publish:${message.id}`);
          if (message.id === failed.id) {
            throw new SqsPublishTimeoutError(DEFAULT_OPTIONS.publishTimeoutMs);
          }
        },
      },
      DEFAULT_OPTIONS,
      { now: () => new Date(NOW) },
      metrics,
    );

    const result = await worker.runOnce();

    expect(calls).toEqual([
      `publish:${failed.id}`,
      `retry:${failed.id}:${failed.leaseToken}:${NOW.toISOString()}:SqsPublishTimeoutError: SQS publish exceeded the ${DEFAULT_OPTIONS.publishTimeoutMs} ms timeout:${DEFAULT_OPTIONS.maxBackoffMs}`,
      `publish:${succeeded.id}`,
      `mark:${succeeded.id}:${succeeded.leaseToken}`,
    ]);
    expect(result.publicationFailures).toBe(1);
    expect(result.retryScheduled).toBe(1);
    expect(metrics.snapshot().retries).toBe(1);
    expect(result.published).toBe(1);
    expect(result.confirmed).toBe(1);
  });

  it('aborts the active publish on shutdown, schedules retry, and skips the rest of the batch', async () => {
    const active = createClaimedMessage();
    const skipped = createClaimedMessage();
    const publishStarted = deferred<void>();
    const abortObserved = deferred<void>();
    const publishedIds: string[] = [];
    const retryCalls: string[] = [];
    let markCalls = 0;
    const repository = createRepository({
      async claimDue() {
        return [active, skipped];
      },
      async scheduleRetry(id, token) {
        retryCalls.push(`${id}:${token}`);
        return true;
      },
      async markPublished() {
        markCalls += 1;
        return true;
      },
    });
    const worker = createWorker(repository, {
      async publish(message, options) {
        publishedIds.push(message.id);
        publishStarted.resolve();

        if (message.id === active.id) {
          await new Promise<void>((_resolve, reject) => {
            const signal = options?.signal;
            if (!signal) {
              reject(new Error('Expected shutdown AbortSignal'));
              return;
            }

            const rejectOnAbort = () => {
              abortObserved.resolve();
              reject(signal.reason);
            };
            if (signal.aborted) {
              rejectOnAbort();
            } else {
              signal.addEventListener('abort', rejectOnAbort, { once: true });
            }
          });
        }
      },
    });

    const run = worker.runOnce();
    await publishStarted.promise;
    await worker.stopAndWait();
    await abortObserved.promise;
    const result = await run;

    expect(publishedIds).toEqual([active.id]);
    expect(retryCalls).toEqual([`${active.id}:${active.leaseToken}`]);
    expect(markCalls).toBe(0);
    expect(result.publicationFailures).toBe(1);
    expect(result.retryScheduled).toBe(1);
  });

  it('records stale lease results without trying another update path', async () => {
    const message = createClaimedMessage();
    const leaseToken = message.leaseToken;
    if (leaseToken === undefined) {
      throw new Error('Claimed message has no lease token');
    }
    let saveCalls = 0;
    const repository = createRepository({
      async claimDue() {
        return [message];
      },
      async markPublished(id, token) {
        expect(id).toBe(message.id);
        expect(token).toBe(leaseToken);
        return false;
      },
      async save() {
        saveCalls += 1;
      },
    });
    const result = await createWorker(repository, {
      async publish() {},
    }).runOnce();

    expect(result.published).toBe(1);
    expect(result.confirmed).toBe(0);
    expect(result.staleConfirmations).toBe(1);
    expect(saveCalls).toBe(0);
  });

  it('records a stale retry lease and continues after database errors', async () => {
    const failed = createClaimedMessage();
    const succeeded = createClaimedMessage();
    const repository = createRepository({
      async claimDue() {
        return [failed, succeeded];
      },
      async scheduleRetry() {
        return false;
      },
      async markPublished() {
        throw new Error('postgres unavailable');
      },
    });
    let publishCalls = 0;
    const result = await createWorker(repository, {
      async publish() {
        publishCalls += 1;
        if (publishCalls === 1) {
          throw new Error('broker unavailable');
        }
      },
    }).runOnce();

    expect(publishCalls).toBe(2);
    expect(result.staleRetries).toBe(1);
    expect(result.confirmationErrors).toBe(1);
    expect(result.confirmed).toBe(0);
  });

  it('records retry persistence errors and still processes later messages', async () => {
    const failed = createClaimedMessage();
    const succeeded = createClaimedMessage();
    const repository = createRepository({
      async claimDue() {
        return [failed, succeeded];
      },
      async scheduleRetry() {
        throw new Error('postgres unavailable');
      },
      async markPublished() {
        return true;
      },
    });
    let publishCalls = 0;
    const result = await createWorker(repository, {
      async publish() {
        publishCalls += 1;
        if (publishCalls === 1) {
          throw new Error('broker unavailable');
        }
      },
    }).runOnce();

    expect(publishCalls).toBe(2);
    expect(result.retryErrors).toBe(1);
    expect(result.retryScheduled).toBe(0);
    expect(result.confirmed).toBe(1);
  });

  it('does not publish a claimed message without a lease token', async () => {
    const message = createUnclaimedMessage();
    let publishCalls = 0;
    const result = await createWorker(
      createRepository({
        async claimDue() {
          return [message];
        },
      }),
      {
        async publish() {
          publishCalls += 1;
        },
      },
    ).runOnce();

    expect(publishCalls).toBe(0);
    expect(result.invalidClaims).toBe(1);
  });

  it('rejects a claim failure explicitly', async () => {
    const error = new Error('database unavailable');
    const worker = createWorker(
      createRepository({
        async claimDue() {
          throw error;
        },
      }),
      { async publish() {} },
    );

    expect(await captureRejection(worker.runOnce())).toBe(error);
  });

  it('coalesces overlapping runOnce calls into one active cycle', async () => {
    const claim = deferred<OutboxMessage[]>();
    let claimCalls = 0;
    const worker = createWorker(
      createRepository({
        claimDue() {
          claimCalls += 1;
          return claim.promise;
        },
      }),
      { async publish() {} },
    );

    const firstRun = worker.runOnce();
    const overlappingRun = worker.runOnce();

    expect(overlappingRun).toBe(firstRun);
    expect(claimCalls).toBe(1);
    claim.resolve([]);
    await firstRun;
  });

  it('stops accepting cycles and waits for the active run during shutdown', async () => {
    const claim = deferred<OutboxMessage[]>();
    const worker = createWorker(
      createRepository({
        claimDue() {
          return claim.promise;
        },
      }),
      { async publish() {} },
    );
    const run = worker.runOnce();
    let shutdownFinished = false;
    const shutdown = worker.stopAndWait().then(() => {
      shutdownFinished = true;
    });

    const rejection = await captureRejection(worker.runOnce());
    if (!(rejection instanceof Error)) {
      throw new Error('Expected the stopped worker to reject new cycles');
    }
    expect(rejection.message).toContain('shutting down');
    expect(shutdownFinished).toBe(false);
    claim.resolve([]);
    await Promise.all([run, shutdown]);
    expect(shutdownFinished).toBe(true);
  });
});

function createWorker(
  repository: OutboxRepository,
  publisher: IntegrationEventPublisher,
  options: OutboxWorkerOptions = DEFAULT_OPTIONS,
  clock: OutboxWorkerClock = { now: () => new Date(NOW) },
  metrics?: MetricsService,
): OutboxPublisherWorker {
  return new OutboxPublisherWorker(
    repository,
    publisher,
    options,
    clock,
    metrics,
  );
}

function createRepository(
  overrides: Partial<OutboxRepository> = {},
): OutboxRepository {
  return {
    async findByEventId() {
      return null;
    },
    async findDueUnpublished() {
      return [];
    },
    async claimDue() {
      return [];
    },
    async markPublished() {
      return true;
    },
    async scheduleRetry() {
      return true;
    },
    async save() {},
    ...overrides,
  };
}

function createClaimedMessage(): OutboxMessage {
  const message = createUnclaimedMessage();
  message.claim(
    randomUUID(),
    new Date(NOW.getTime() + DEFAULT_OPTIONS.leaseDurationMs),
    new Date(message.createdAt),
  );
  return message;
}

function createUnclaimedMessage(): OutboxMessage {
  const eventId = randomUUID();
  const aggregateId = randomUUID();
  const createdAt = new Date('2026-11-27T17:00:00.000Z');
  const payload = {
    eventId,
    eventType: 'WalletBalanceChanged',
    aggregateId,
    correlationId: randomUUID(),
    occurredAt: createdAt.toISOString(),
    version: 1,
    data: {},
  } satisfies JsonObject;

  return OutboxMessage.enqueue({
    id: randomUUID(),
    eventId,
    eventType: 'WalletBalanceChanged',
    eventVersion: 1,
    aggregateType: 'Wallet',
    aggregateId,
    payload,
    occurredAt: createdAt,
    createdAt,
  });
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });

  return { promise, resolve };
}

async function captureRejection(operation: Promise<unknown>): Promise<unknown> {
  try {
    await operation;
  } catch (error) {
    return error;
  }

  throw new Error('Expected operation to reject');
}
