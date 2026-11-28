import { describe, expect, it } from 'bun:test';

import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../../../../src/application/ports/scheduling/timeout-scheduler';
import {
  OutboxWorkerScheduler,
  type OutboxWorkerRunner,
} from '../../../../../src/application/workers/outbox/outbox-worker-scheduler';
import type { OutboxWorkerOptions } from '../../../../../src/application/workers/outbox/outbox-worker.options';
import type { OutboxWorkerRunResult } from '../../../../../src/application/workers/outbox/outbox-publisher-worker';

const ENABLED_OPTIONS: OutboxWorkerOptions = {
  enabled: true,
  pollIntervalMs: 5_000,
  batchSize: 10,
  publishTimeoutMs: 10_000,
  leaseMarginPerMessageMs: 5_000,
  leaseDurationMs: 180_000,
  maxBackoffMs: 300_000,
  shutdownTimeoutMs: 30_000,
};

describe('OutboxWorkerScheduler', () => {
  it('does not schedule polling when disabled', async () => {
    const timeout = new FakeTimeout();
    let runCalls = 0;
    const scheduler = new OutboxWorkerScheduler(
      createRunner(() => {
        runCalls += 1;
        return Promise.resolve(emptyResult());
      }),
      { ...ENABLED_OPTIONS, enabled: false },
      timeout,
    );

    scheduler.onModuleInit();
    expect(timeout.scheduled).toHaveLength(0);
    await scheduler.beforeApplicationShutdown();

    expect(timeout.scheduled).toHaveLength(1);
    expect(timeout.scheduled[0]?.cancelled).toBe(true);
    expect(runCalls).toBe(0);
  });

  it('runs automatically and schedules the next cycle only after the current one finishes', async () => {
    const timeout = new FakeTimeout();
    const currentRun = deferred<OutboxWorkerRunResult>();
    const secondSchedule = deferred<void>();
    let runCalls = 0;
    timeout.onSchedule = (count) => {
      if (count === 2) {
        secondSchedule.resolve();
      }
    };
    const scheduler = new OutboxWorkerScheduler(
      createRunner(() => {
        runCalls += 1;
        return currentRun.promise;
      }),
      ENABLED_OPTIONS,
      timeout,
    );

    scheduler.onModuleInit();
    expect(timeout.scheduled[0]?.delayMs).toBe(ENABLED_OPTIONS.pollIntervalMs);
    timeout.fire(timeout.scheduled[0]);
    expect(runCalls).toBe(1);
    expect(timeout.scheduled).toHaveLength(1);

    currentRun.resolve(emptyResult());
    await secondSchedule.promise;
    expect(timeout.scheduled).toHaveLength(2);
    expect(timeout.scheduled[1]?.delayMs).toBe(ENABLED_OPTIONS.pollIntervalMs);
    await scheduler.beforeApplicationShutdown();
  });

  it('cancels the timer and waits for an in-flight cycle on shutdown', async () => {
    const timeout = new FakeTimeout();
    const currentRun = deferred<OutboxWorkerRunResult>();
    let runCalls = 0;
    let stopCalls = 0;
    let stopped = false;
    const runner: OutboxWorkerRunner = {
      runOnce() {
        runCalls += 1;
        return currentRun.promise;
      },
      async stopAndWait() {
        stopCalls += 1;
        await currentRun.promise;
        stopped = true;
      },
    };
    const scheduler = new OutboxWorkerScheduler(
      runner,
      ENABLED_OPTIONS,
      timeout,
    );

    scheduler.onModuleInit();
    const firstTimer = timeout.scheduled[0];
    timeout.fire(firstTimer);
    const shutdown = scheduler.beforeApplicationShutdown();

    expect(stopCalls).toBe(1);
    expect(stopped).toBe(false);
    expect(runCalls).toBe(1);
    currentRun.resolve(emptyResult());
    await shutdown;

    expect(stopped).toBe(true);
    expect(timeout.scheduled).toHaveLength(2);
    expect(timeout.scheduled[1]?.cancelled).toBe(true);
    expect(firstTimer?.cancelled).toBe(false);
  });

  it('returns after the shutdown deadline when an active cycle does not finish', async () => {
    const timeout = new FakeTimeout();
    const currentRun = deferred<OutboxWorkerRunResult>();
    let stopCalls = 0;
    const runner: OutboxWorkerRunner = {
      runOnce: () => currentRun.promise,
      async stopAndWait() {
        stopCalls += 1;
        await currentRun.promise;
      },
    };
    const scheduler = new OutboxWorkerScheduler(
      runner,
      ENABLED_OPTIONS,
      timeout,
    );

    scheduler.onModuleInit();
    timeout.fire(timeout.scheduled[0]);
    const shutdown = scheduler.beforeApplicationShutdown();
    const shutdownTimer = timeout.scheduled[1];

    expect(stopCalls).toBe(1);
    expect(shutdownTimer?.delayMs).toBe(ENABLED_OPTIONS.shutdownTimeoutMs);
    timeout.fire(shutdownTimer);
    await shutdown;

    currentRun.resolve(emptyResult());
    await Promise.resolve();
    expect(timeout.scheduled).toHaveLength(2);
  });

  it('cancels a pending timer before it can start a new cycle', async () => {
    const timeout = new FakeTimeout();
    let runCalls = 0;
    const scheduler = new OutboxWorkerScheduler(
      createRunner(() => {
        runCalls += 1;
        return Promise.resolve(emptyResult());
      }),
      ENABLED_OPTIONS,
      timeout,
    );

    scheduler.onModuleInit();
    const pendingTimer = timeout.scheduled[0];
    await scheduler.beforeApplicationShutdown();
    timeout.fire(pendingTimer);

    expect(pendingTimer?.cancelled).toBe(true);
    expect(runCalls).toBe(0);
  });
});

class FakeTimeout implements TimeoutScheduler {
  readonly scheduled: Array<{
    callback: () => void;
    delayMs: number;
    cancelled: boolean;
    fired: boolean;
  }> = [];
  onSchedule?: (count: number) => void;

  schedule(callback: () => void, delayMs: number): ScheduledTimeout {
    const task = { callback, delayMs, cancelled: false, fired: false };
    this.scheduled.push(task);
    this.onSchedule?.(this.scheduled.length);

    return {
      cancel() {
        task.cancelled = true;
      },
    };
  }

  fire(
    task:
      | {
          callback: () => void;
          cancelled: boolean;
          fired: boolean;
        }
      | undefined,
  ): void {
    if (!task || task.cancelled || task.fired) {
      return;
    }

    task.fired = true;
    task.callback();
  }
}

function createRunner(
  runOnce: () => Promise<OutboxWorkerRunResult>,
): OutboxWorkerRunner {
  return {
    runOnce,
    async stopAndWait() {},
  };
}

function emptyResult(): OutboxWorkerRunResult {
  return {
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
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });

  return { promise, resolve };
}
