import { describe, expect, it } from 'bun:test';
import type { ConfigService } from '@nestjs/config';

import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../../../../src/application/ports/scheduling/timeout-scheduler';
import {
  PendingReferenceWorkerScheduler,
  type PendingReferenceBatchRunner,
  type PendingReferenceSchedulerOptions,
} from '../../../../../src/application/workers/pending-reference/pending-reference-worker-scheduler';
import { createPendingReferenceWorkerOptions } from '../../../../../src/application/workers/pending-reference/pending-reference-worker.options';

const OPTIONS: PendingReferenceSchedulerOptions = {
  enabled: true,
  pollIntervalMs: 5_000,
  backoffMinMs: 1_000,
  backoffMaxMs: 4_000,
  shutdownTimeoutMs: 20_000,
};

describe('PendingReferenceWorkerScheduler', () => {
  it('does not schedule anything when disabled', async () => {
    const timers = new FakeTimeout();
    const runner = createRunner(async () => {});
    const scheduler = new PendingReferenceWorkerScheduler(
      runner,
      { ...OPTIONS, enabled: false },
      timers,
    );

    scheduler.onModuleInit();
    await scheduler.stop();

    expect(timers.tasks.filter((task) => !task.cancelled)).toHaveLength(0);
    expect(runner.runCalls).toBe(0);
  });

  it('schedules the next cycle only after the current one finishes', async () => {
    const timers = new FakeTimeout();
    const run = deferred<void>();
    const runner = createRunner(() => run.promise);
    const scheduler = new PendingReferenceWorkerScheduler(
      runner,
      OPTIONS,
      timers,
    );

    scheduler.onModuleInit();
    expect(timers.tasks[0]?.delayMs).toBe(5_000);
    timers.fire(0);
    timers.fire(0);
    expect(runner.runCalls).toBe(1);
    expect(timers.tasks).toHaveLength(1);

    run.resolve();
    await timers.waitFor(2);
    expect(timers.tasks[1]?.delayMs).toBe(5_000);
    await scheduler.stop();
    expect(timers.tasks[1]?.cancelled).toBe(true);
  });

  it('backs off exponentially on failures up to the max and resets on success', async () => {
    const timers = new FakeTimeout();
    const outcomes = [false, false, false, false, true];
    let index = 0;
    const scheduler = new PendingReferenceWorkerScheduler(
      createRunner(async () => {
        if (!outcomes[index++]) {
          throw new Error('boom');
        }
      }),
      OPTIONS,
      timers,
    );

    scheduler.onModuleInit();
    for (let i = 0; i < outcomes.length; i += 1) {
      timers.fire(i);
      await timers.waitFor(i + 2);
    }

    expect(timers.tasks.map((task) => task.delayMs)).toEqual([
      5_000, 1_000, 2_000, 4_000, 4_000, 5_000,
    ]);
    await scheduler.stop();
  });

  it('calls stopAndWait, waits for the active cycle and does not reschedule', async () => {
    const timers = new FakeTimeout();
    const run = deferred<void>();
    const runner = createRunner(() => run.promise);
    const scheduler = new PendingReferenceWorkerScheduler(
      runner,
      OPTIONS,
      timers,
    );

    scheduler.onModuleInit();
    timers.fire(0);
    let stopped = false;
    const stopping = scheduler.stop().then(() => {
      stopped = true;
    });
    await Promise.resolve();

    expect(runner.stopCalls).toBe(1);
    expect(stopped).toBe(false);
    expect(timers.tasks[1]?.delayMs).toBe(OPTIONS.shutdownTimeoutMs);

    run.resolve();
    await stopping;

    expect(stopped).toBe(true);
    expect(timers.tasks).toHaveLength(2);
    expect(timers.tasks[1]?.cancelled).toBe(true);
  });

  it('terminates the process after the shutdown timeout when the cycle hangs', async () => {
    const timers = new FakeTimeout();
    const run = deferred<void>();
    const exits: number[] = [];
    const scheduler = new PendingReferenceWorkerScheduler(
      createRunner(() => run.promise),
      OPTIONS,
      timers,
      (code) => exits.push(code),
    );

    scheduler.onModuleInit();
    timers.fire(0);
    const stopping = scheduler.stop();
    timers.fire(1);
    const failure = await stopping.then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(failure).toBeInstanceOf(Error);
    if (!(failure instanceof Error)) throw new Error('Expected shutdown error');
    expect(failure.message).toContain('did not stop within');
    expect(exits).toEqual([1]);

    run.resolve();
    await Promise.resolve();
    await Promise.resolve();
    expect(timers.tasks).toHaveLength(2);
  });

  it('does not start a cycle from a timer cancelled by stop', async () => {
    const timers = new FakeTimeout();
    const runner = createRunner(async () => {});
    const scheduler = new PendingReferenceWorkerScheduler(
      runner,
      OPTIONS,
      timers,
    );

    scheduler.onModuleInit();
    const pending = timers.tasks[0];
    await scheduler.stop();
    timers.fire(0);

    expect(pending?.cancelled).toBe(true);
    expect(runner.runCalls).toBe(0);
  });
});

describe('createPendingReferenceWorkerOptions', () => {
  it('resolves safe defaults', () => {
    const options = createPendingReferenceWorkerOptions(config({}));

    expect(options).toMatchObject({
      enabled: false,
      backoffMinMs: 1_000,
      backoffMaxMs: 300_000,
      maxErrors: 8,
      transactionTimeoutMs: 10_000,
      shutdownTimeoutMs: 30_000,
      leaseDurationMs: 30_000,
    });
  });

  it('reads configured values', () => {
    const options = createPendingReferenceWorkerOptions(
      config({
        PENDING_REFERENCE_WORKER_ENABLED: 'true',
        PENDING_REFERENCE_WORKER_POLL_INTERVAL_MS: '1000',
        PENDING_REFERENCE_WORKER_BATCH_SIZE: '5',
        PENDING_REFERENCE_WORKER_BACKOFF_MIN_MS: '10',
        PENDING_REFERENCE_WORKER_BACKOFF_MAX_MS: '20',
        PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS: '1000',
        PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS: '3000',
        PENDING_REFERENCE_WORKER_MAX_ERRORS: '3',
        PENDING_REFERENCE_WORKER_LEASE_DURATION_MS: '7000',
      }),
    );

    expect(options).toMatchObject({
      enabled: true,
      pollIntervalMs: 1_000,
      batchSize: 5,
      backoffMinMs: 10,
      backoffMaxMs: 20,
      transactionTimeoutMs: 1_000,
      shutdownTimeoutMs: 3_000,
      maxErrors: 3,
      leaseDurationMs: 7_000,
    });
  });

  it('accepts the documented example values', () => {
    expect(() =>
      createPendingReferenceWorkerOptions(
        config({
          PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS: '10000',
          PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS: '30000',
          PENDING_REFERENCE_WORKER_LEASE_DURATION_MS: '30000',
        }),
      ),
    ).not.toThrow();
  });

  it.each([
    [{ PENDING_REFERENCE_WORKER_ENABLED: 'yes' }, 'must be "true" or "false"'],
    [{ PENDING_REFERENCE_WORKER_BATCH_SIZE: '0' }, 'between 1 and 100'],
    [{ PENDING_REFERENCE_WORKER_MAX_ERRORS: '1.5' }, 'positive integer'],
    [
      {
        PENDING_REFERENCE_WORKER_BACKOFF_MIN_MS: '500',
        PENDING_REFERENCE_WORKER_BACKOFF_MAX_MS: '100',
      },
      'must not exceed',
    ],
    [
      {
        PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS: '1000',
        PENDING_REFERENCE_WORKER_LEASE_DURATION_MS: '2000',
      },
      'LEASE_DURATION_MS must exceed 2000',
    ],
    [
      {
        PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS: '1000',
        PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS: '999',
      },
      'SHUTDOWN_TIMEOUT_MS must be at least 1000',
    ],
  ])('rejects invalid configuration %#', (values, message) => {
    expect(() => createPendingReferenceWorkerOptions(config(values))).toThrow(
      message,
    );
  });
});

function config(values: Record<string, string>): ConfigService {
  return {
    get: (key: string) => values[key],
  } as unknown as ConfigService;
}

function createRunner(
  runBatch: () => Promise<void>,
): PendingReferenceBatchRunner & { runCalls: number; stopCalls: number } {
  let active: Promise<void> | undefined;
  const runner = {
    runCalls: 0,
    stopCalls: 0,
    runBatch() {
      runner.runCalls += 1;
      active = runBatch();
      return active;
    },
    async stopAndWait() {
      runner.stopCalls += 1;
      await active?.catch(() => undefined);
    },
  };

  return runner;
}

class FakeTimeout implements TimeoutScheduler {
  readonly tasks: Array<{
    callback: () => void;
    delayMs: number;
    cancelled: boolean;
    fired: boolean;
  }> = [];
  private readonly waiters: Array<[number, () => void]> = [];

  schedule(callback: () => void, delayMs: number): ScheduledTimeout {
    const task = { callback, delayMs, cancelled: false, fired: false };
    this.tasks.push(task);
    for (const [count, resolve] of this.waiters) {
      if (count === this.tasks.length) {
        resolve();
      }
    }

    return {
      cancel() {
        task.cancelled = true;
      },
    };
  }

  fire(index: number): void {
    const task = this.tasks[index];
    if (!task || task.cancelled || task.fired) {
      return;
    }

    task.fired = true;
    task.callback();
  }

  waitFor(count: number): Promise<void> {
    if (this.tasks.length >= count) {
      return Promise.resolve();
    }

    return new Promise((resolve) => this.waiters.push([count, resolve]));
  }
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });

  return { promise, resolve };
}
