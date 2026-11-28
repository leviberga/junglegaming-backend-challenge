import { Injectable } from '@nestjs/common';
import { DeadlockException, LockWaitTimeoutException } from '@mikro-orm/core';

@Injectable()
export class MetricsService {
  private readonly transactions: Record<string, number> = {};
  private duplicates = 0;
  private retries = 0;
  private lockConflicts = 0;
  private reconciliationDivergences = 0;
  private processingCount = 0;
  private processingDurationMs = 0;

  transaction(status: string, replay: boolean): void {
    if (replay) this.duplicates++;
    else this.transactions[status] = (this.transactions[status] ?? 0) + 1;
  }

  duplicate(): void {
    this.duplicates++;
  }

  retry(): void {
    this.retries++;
  }

  divergence(): void {
    this.reconciliationDivergences++;
  }

  duration(ms: number): void {
    this.processingCount++;
    this.processingDurationMs += Math.max(0, ms);
  }

  error(error: unknown): void {
    if (isLockConflict(error)) this.lockConflicts++;
  }

  snapshot() {
    return {
      transactionsByStatus: { ...this.transactions },
      duplicates: this.duplicates,
      retries: this.retries,
      lockConflicts: this.lockConflicts,
      reconciliationDivergences: this.reconciliationDivergences,
      processingLatency: {
        count: this.processingCount,
        totalMs: this.processingDurationMs,
      },
    };
  }
}

function isLockConflict(error: unknown): boolean {
  const seen = new Set<object>();
  while (typeof error === 'object' && error !== null && !seen.has(error)) {
    if (
      error instanceof DeadlockException ||
      error instanceof LockWaitTimeoutException
    )
      return true;
    if (
      'code' in error &&
      (error.code === '40P01' ||
        error.code === '55P03' ||
        error.code === '40001')
    )
      return true;
    seen.add(error);
    error = 'cause' in error ? error.cause : undefined;
  }
  return false;
}
