import { ConsoleLogger, Inject, Injectable, Optional } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

import { DomainError } from '../../../domain/shared/errors/domain.error';
import type {
  PendingReferenceClaim,
  PendingReferenceJobPolicy,
} from '../../../application/ports/repositories/pending-reference-job.repository';
import { ProcessWagerTransactionUseCase } from '../../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import {
  PENDING_REFERENCE_WORKER_OPTIONS,
  type PendingReferenceWorkerOptions,
} from '../../../application/workers/pending-reference/pending-reference-worker.options';
import { MikroOrmTransactionManager } from './mikro-orm-transaction-manager';
import { MikroOrmPendingReferenceJobRepository } from './repositories/mikro-orm-pending-reference-job.repository';
import { MikroOrmWalletRepository } from './repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from './repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from './repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmOutboxRepository } from './repositories/mikro-orm-outbox.repository';
import { MetricsService } from '../../../observability/metrics.service';

@Injectable()
export class PendingReferenceRecoveryWorker {
  private readonly logger = new ConsoleLogger({
    context: PendingReferenceRecoveryWorker.name,
    json: true,
  });
  private activeRun?: Promise<void>;
  private stopping = false;

  constructor(
    @Inject(EntityManager) private readonly em: EntityManager,
    @Inject(PENDING_REFERENCE_WORKER_OPTIONS)
    private readonly options: PendingReferenceWorkerOptions,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  runBatch(): Promise<void> {
    if (this.stopping) {
      return Promise.reject(new Error('Pending reference worker is stopping'));
    }
    if (this.activeRun) return this.activeRun;
    const run = this.executeBatch();
    this.activeRun = run;
    void run.then(
      () => this.clearRun(run),
      () => this.clearRun(run),
    );
    return run;
  }

  async stopAndWait(): Promise<void> {
    this.stopping = true;
    if (this.activeRun) await this.activeRun;
  }

  async unblock(transactionId: string): Promise<boolean> {
    return this.inTransaction(({ jobs }) => jobs.unblock(transactionId));
  }

  async inspect(transactionId: string) {
    return this.inTransaction(({ jobs }) =>
      jobs.findByTransactionId(transactionId),
    );
  }

  private clearRun(run: Promise<void>): void {
    if (this.activeRun === run) this.activeRun = undefined;
  }

  private get policy(): PendingReferenceJobPolicy {
    return {
      leaseDurationMs: this.options.leaseDurationMs,
      backoffMinMs: this.options.backoffMinMs,
      backoffMaxMs: this.options.backoffMaxMs,
      maxErrors: this.options.maxErrors,
    };
  }

  private async executeBatch(): Promise<void> {
    for (
      let count = 0;
      count < this.options.batchSize && !this.stopping;
      count++
    ) {
      const selected = await this.inTransaction(({ jobs }) =>
        jobs.claimNext(this.policy),
      );
      if (!selected) return;
      if (selected.kind === 'recovered') continue;
      await this.executeClaim(selected.claim);
    }
  }

  private async executeClaim(claim: PendingReferenceClaim): Promise<void> {
    const started = performance.now();
    try {
      const resumed = await this.inTransaction(
        async ({ jobs, useCase, transactions }) => {
          const locked = await jobs.lockClaim(claim);
          if (!locked) return;
          const transaction = await transactions.findById(claim.transactionId);
          const context = await transactions.findPendingReferenceContext(
            claim.transactionId,
          );
          const result = await useCase.resumePendingReference(
            claim.transactionId,
          );
          if (result.kind === 'still_missing') {
            await jobs.scheduleMissing(claim, this.policy);
          }
          return { result, context, transaction };
        },
      );
      if (resumed) {
        this.logger.log({
          event: 'pending_reference.attempt_completed',
          transactionId: claim.transactionId,
          ...(resumed.context
            ? { correlationId: resumed.context.correlationId }
            : {}),
          ...(resumed.context?.causationId
            ? { messageId: resumed.context.causationId }
            : {}),
          ...(resumed.transaction
            ? {
                walletId: resumed.transaction.walletId,
                providerId: resumed.transaction.providerId,
              }
            : {}),
          result: resumed.result.kind,
        });
      }
      if (
        resumed?.result.kind === 'processed' ||
        resumed?.result.kind === 'rejected'
      ) {
        this.metrics?.transaction(resumed.result.transaction.status, false);
      } else if (resumed?.result.kind === 'still_missing') {
        this.metrics?.retry();
      }
    } catch (error) {
      this.metrics?.error(error);
      const blockImmediately = error instanceof DomainError;
      const description =
        error instanceof DomainError ? error.code : 'TECHNICAL_ERROR';
      let recorded: boolean;
      try {
        recorded = await this.inTransaction(({ jobs }) =>
          jobs.recordFailure(claim, description, blockImmediately, this.policy),
        );
      } catch (recordingError) {
        this.logger.error({
          event: 'pending_reference.failure_recording_failed',
          transactionId: claim.transactionId,
          errorType: error instanceof Error ? error.name : 'unknown',
          recordingErrorType:
            recordingError instanceof Error ? recordingError.name : 'unknown',
        });
        throw recordingError;
      }
      this.logger.error({
        event: 'pending_reference.attempt_failed',
        transactionId: claim.transactionId,
        jobId: claim.jobId,
        revision: claim.revision,
        errorType: error instanceof Error ? error.name : 'unknown',
        recorded,
      });
    } finally {
      this.metrics?.duration(performance.now() - started);
    }
  }

  private async inTransaction<T>(
    operation: (context: {
      jobs: MikroOrmPendingReferenceJobRepository;
      useCase: ProcessWagerTransactionUseCase;
      transactions: MikroOrmWagerTransactionRepository;
    }) => Promise<T>,
  ): Promise<T> {
    const em = this.em.fork({ clear: true, useContext: true });
    const manager = new MikroOrmTransactionManager(em);
    const jobs = new MikroOrmPendingReferenceJobRepository(em);
    const transactions = new MikroOrmWagerTransactionRepository(em);
    const useCase = new ProcessWagerTransactionUseCase(
      new MikroOrmWalletRepository(em),
      new MikroOrmWalletLedgerRepository(em),
      transactions,
      new MikroOrmOutboxRepository(em),
      manager,
    );
    return manager.runInTransaction(async () => {
      const transaction = em.getTransactionContext();
      if (!transaction) throw new Error('Pending worker transaction missing');
      await em
        .getConnection()
        .execute(
          "SELECT set_config('transaction_timeout', ?, true)",
          [`${this.options.transactionTimeoutMs}ms`],
          'all',
          transaction,
        );
      return operation({ jobs, useCase, transactions });
    });
  }
}
