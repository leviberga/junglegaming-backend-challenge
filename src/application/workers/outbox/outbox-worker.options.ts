export const OUTBOX_WORKER_OPTIONS = Symbol('OUTBOX_WORKER_OPTIONS');
export const OUTBOX_WORKER_CLOCK = Symbol('OUTBOX_WORKER_CLOCK');

export interface OutboxWorkerOptions {
  enabled: boolean;
  pollIntervalMs: number;
  batchSize: number;
  publishTimeoutMs: number;
  leaseMarginPerMessageMs: number;
  leaseDurationMs: number;
  maxBackoffMs: number;
  shutdownTimeoutMs: number;
}

export interface OutboxWorkerClock {
  now(): Date;
}
