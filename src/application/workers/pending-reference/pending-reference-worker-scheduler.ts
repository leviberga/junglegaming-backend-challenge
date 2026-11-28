import { ConsoleLogger, Inject, Injectable, Optional } from '@nestjs/common';

import { TIMEOUT_SCHEDULER } from '../../ports/scheduling/timeout-scheduler';
import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../ports/scheduling/timeout-scheduler';
import { PENDING_REFERENCE_WORKER_OPTIONS } from './pending-reference-worker.options';
import type { PendingReferenceWorkerOptions } from './pending-reference-worker.options';

export const PENDING_REFERENCE_WORKER_RUNNER = Symbol(
  'PENDING_REFERENCE_WORKER_RUNNER',
);

export interface PendingReferenceBatchRunner {
  runBatch(): Promise<void>;
  stopAndWait(): Promise<void>;
}

export type PendingReferenceSchedulerOptions = Pick<
  PendingReferenceWorkerOptions,
  | 'enabled'
  | 'pollIntervalMs'
  | 'backoffMinMs'
  | 'backoffMaxMs'
  | 'shutdownTimeoutMs'
>;

export const PENDING_REFERENCE_WORKER_TERMINATE = Symbol(
  'PENDING_REFERENCE_WORKER_TERMINATE',
);

@Injectable()
export class PendingReferenceWorkerScheduler {
  private readonly logger = new ConsoleLogger({
    context: PendingReferenceWorkerScheduler.name,
    json: true,
  });
  private timeout?: ScheduledTimeout;
  private stopping = false;
  private consecutiveFailures = 0;
  private activeCycle?: Promise<void>;

  constructor(
    @Inject(PENDING_REFERENCE_WORKER_RUNNER)
    private readonly runner: PendingReferenceBatchRunner,
    @Inject(PENDING_REFERENCE_WORKER_OPTIONS)
    private readonly options: PendingReferenceSchedulerOptions,
    @Inject(TIMEOUT_SCHEDULER)
    private readonly timeoutScheduler: TimeoutScheduler,
    @Optional()
    @Inject(PENDING_REFERENCE_WORKER_TERMINATE)
    private readonly terminate: (exitCode: number) => void = (exitCode) =>
      process.exit(exitCode),
  ) {}

  onModuleInit(): void {
    if (!this.options.enabled) {
      this.logger.debug({ event: 'pending_reference.scheduler.disabled' });
      return;
    }

    this.logger.log({
      event: 'pending_reference.scheduler.started',
      pollIntervalMs: this.options.pollIntervalMs,
    });
    this.scheduleNext(this.options.pollIntervalMs);
  }

  async beforeApplicationShutdown(): Promise<void> {
    await this.stop();
  }

  async stop(): Promise<void> {
    this.stopping = true;
    this.timeout?.cancel();
    this.timeout = undefined;

    this.logger.log({ event: 'pending_reference.scheduler.stopping' });
    let deadline: ScheduledTimeout | undefined;
    const expired = new Promise<'timeout'>((resolve) => {
      deadline = this.timeoutScheduler.schedule(
        () => resolve('timeout'),
        this.options.shutdownTimeoutMs,
      );
    });

    let failure: string | undefined;
    try {
      const result = await Promise.race([
        this.runner.stopAndWait().then(() => 'stopped' as const),
        expired,
      ]);
      if (result === 'timeout') {
        failure = `Pending reference worker did not stop within ${this.options.shutdownTimeoutMs} ms`;
      }
    } catch (error) {
      failure = 'Pending reference worker failed to stop';
      this.logger.error({
        event: 'pending_reference.scheduler.stop_failed',
        errorType: error instanceof Error ? error.name : 'unknown',
      });
    } finally {
      deadline?.cancel();
    }

    if (failure) {
      // Nest may swallow hook errors; exiting prevents running with active operations.
      this.logger.error({
        event: 'pending_reference.scheduler.shutdown_failed',
        reason: 'shutdown_failed',
        shutdownTimeoutMs: this.options.shutdownTimeoutMs,
        activeCycle: this.activeCycle !== undefined,
      });
      this.terminate(1);
      throw new Error(failure);
    }

    this.logger.log({ event: 'pending_reference.scheduler.stopped' });
  }

  private scheduleNext(delayMs: number): void {
    if (this.stopping || !this.options.enabled) {
      return;
    }

    this.timeout = this.timeoutScheduler.schedule(() => {
      this.timeout = undefined;
      this.startCycle();
    }, delayMs);
  }

  private startCycle(): void {
    if (this.stopping || this.activeCycle) {
      return;
    }

    const cycle: Promise<void> = this.executeCycle().finally(() => {
      if (this.activeCycle === cycle) {
        this.activeCycle = undefined;
      }
    });
    this.activeCycle = cycle;
  }

  private async executeCycle(): Promise<void> {
    let delayMs = this.options.pollIntervalMs;

    try {
      await this.runner.runBatch();
      this.consecutiveFailures = 0;
    } catch (error) {
      this.consecutiveFailures += 1;
      delayMs = this.backoffDelayMs();
      this.logger.error({
        event: 'pending_reference.scheduler.cycle_failed',
        errorType: error instanceof Error ? error.name : 'unknown',
        consecutiveFailures: this.consecutiveFailures,
        retryInMs: delayMs,
      });
    }

    this.activeCycle = undefined;
    this.scheduleNext(delayMs);
  }

  private backoffDelayMs(): number {
    const exponent = Math.min(this.consecutiveFailures - 1, 30);
    return Math.min(
      this.options.backoffMaxMs,
      this.options.backoffMinMs * 2 ** exponent,
    );
  }
}
