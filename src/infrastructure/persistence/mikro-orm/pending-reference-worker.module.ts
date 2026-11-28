import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';

import { TIMEOUT_SCHEDULER } from '../../../application/ports/scheduling/timeout-scheduler';
import type { TimeoutScheduler } from '../../../application/ports/scheduling/timeout-scheduler';
import {
  PENDING_REFERENCE_WORKER_OPTIONS,
  createPendingReferenceWorkerOptions,
} from '../../../application/workers/pending-reference/pending-reference-worker.options';
import {
  PENDING_REFERENCE_WORKER_RUNNER,
  PendingReferenceWorkerScheduler,
} from '../../../application/workers/pending-reference/pending-reference-worker-scheduler';
import { PendingReferenceRecoveryWorker } from './pending-reference-recovery.worker';

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: PENDING_REFERENCE_WORKER_OPTIONS,
      inject: [ConfigService],
      useFactory: createPendingReferenceWorkerOptions,
    },
    {
      provide: TIMEOUT_SCHEDULER,
      useValue: {
        schedule(callback, delayMs) {
          const timer = setTimeout(callback, delayMs);
          return { cancel: () => clearTimeout(timer) };
        },
      } satisfies TimeoutScheduler,
    },
    PendingReferenceRecoveryWorker,
    {
      provide: PENDING_REFERENCE_WORKER_RUNNER,
      useExisting: PendingReferenceRecoveryWorker,
    },
    PendingReferenceWorkerScheduler,
  ],
  exports: [PendingReferenceRecoveryWorker],
})
export class PendingReferenceWorkerModule {}
