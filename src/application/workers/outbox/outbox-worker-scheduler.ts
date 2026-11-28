import {
  BeforeApplicationShutdown,
  ConsoleLogger,
  Inject,
  Injectable,
  OnModuleInit,
} from '@nestjs/common';

import { TIMEOUT_SCHEDULER } from '../../ports/scheduling/timeout-scheduler';
import type {
  ScheduledTimeout,
  TimeoutScheduler,
} from '../../ports/scheduling/timeout-scheduler';
import { OUTBOX_WORKER_OPTIONS } from './outbox-worker.options';
import type { OutboxWorkerOptions } from './outbox-worker.options';
import type { OutboxWorkerRunResult } from './outbox-publisher-worker';
import { OutboxPublisherWorker } from './outbox-publisher-worker';

export interface OutboxWorkerRunner {
  runOnce(): Promise<OutboxWorkerRunResult>;
  stopAndWait(): Promise<void>;
}

@Injectable()
export class OutboxWorkerScheduler
  implements OnModuleInit, BeforeApplicationShutdown
{
  private readonly logger = new ConsoleLogger({
    context: OutboxWorkerScheduler.name,
    json: true,
  });
  private timeout?: ScheduledTimeout;
  private shutdownTimeout?: ScheduledTimeout;
  private stopping = false;
  private activeCycle?: Promise<OutboxWorkerRunResult>;

  constructor(
    @Inject(OutboxPublisherWorker)
    private readonly worker: OutboxWorkerRunner,
    @Inject(OUTBOX_WORKER_OPTIONS)
    private readonly options: OutboxWorkerOptions,
    @Inject(TIMEOUT_SCHEDULER)
    private readonly timeoutScheduler: TimeoutScheduler,
  ) {}

  onModuleInit(): void {
    if (!this.options.enabled) {
      this.logger.debug({ event: 'outbox.scheduler.disabled' });
      return;
    }

    this.logger.log({
      event: 'outbox.scheduler.started',
      pollIntervalMs: this.options.pollIntervalMs,
    });
    this.scheduleNext();
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopping = true;
    this.timeout?.cancel();
    this.timeout = undefined;

    this.logger.log({ event: 'outbox.scheduler.stopping' });
    const workerStopped = this.worker.stopAndWait().then(
      () => 'stopped' as const,
      (error: unknown) => {
        this.logger.error({
          event: 'outbox.scheduler.shutdown_failed',
          error: error instanceof Error ? error.message : String(error),
        });
        return 'failed' as const;
      },
    );
    const shutdownDeadline = new Promise<'timeout'>((resolve) => {
      this.shutdownTimeout = this.timeoutScheduler.schedule(
        () => resolve('timeout'),
        this.options.shutdownTimeoutMs,
      );
    });

    const shutdownResult = await Promise.race([
      workerStopped,
      shutdownDeadline,
    ]);
    this.shutdownTimeout?.cancel();
    this.shutdownTimeout = undefined;

    if (shutdownResult === 'stopped') {
      this.logger.log({ event: 'outbox.scheduler.stopped' });
      return;
    }

    if (shutdownResult === 'timeout') {
      this.logger.error({
        event: 'outbox.scheduler.shutdown_timeout',
        shutdownTimeoutMs: this.options.shutdownTimeoutMs,
        activeCycle: this.activeCycle !== undefined,
      });
    }
  }

  private scheduleNext(): void {
    if (this.stopping || !this.options.enabled) {
      return;
    }

    this.timeout = this.timeoutScheduler.schedule(() => {
      this.timeout = undefined;
      this.startCycle();
    }, this.options.pollIntervalMs);
  }

  private startCycle(): void {
    if (this.stopping) {
      return;
    }

    const cycle = this.worker.runOnce();
    this.activeCycle = cycle;
    void cycle.then(
      () => this.finishCycle(cycle),
      (error: unknown) => {
        this.logger.error({
          event: 'outbox.scheduler.cycle_failed',
          error: error instanceof Error ? error.message : String(error),
        });
        this.finishCycle(cycle);
      },
    );
  }

  private finishCycle(cycle: Promise<OutboxWorkerRunResult>): void {
    if (this.activeCycle === cycle) {
      this.activeCycle = undefined;
    }
    this.scheduleNext();
  }
}
