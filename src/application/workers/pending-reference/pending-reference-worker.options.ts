import type { ConfigService } from '@nestjs/config';

export const PENDING_REFERENCE_WORKER_OPTIONS = Symbol(
  'PENDING_REFERENCE_WORKER_OPTIONS',
);

export interface PendingReferenceWorkerOptions {
  enabled: boolean;
  pollIntervalMs: number;
  batchSize: number;
  backoffMinMs: number;
  backoffMaxMs: number;
  transactionTimeoutMs: number;
  shutdownTimeoutMs: number;
  maxErrors: number;
  leaseDurationMs: number;
}

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const MAX_BATCH_SIZE = 100;
const MAX_ERRORS_LIMIT = 1_000;
const DEFAULT_TRANSACTION_TIMEOUT_MS = 10_000;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 30_000;
const DEFAULT_LEASE_DURATION_MS = 30_000;
const LEASE_TRANSACTION_MULTIPLIER = 2;

export function createPendingReferenceWorkerOptions(
  configService: ConfigService,
): PendingReferenceWorkerOptions {
  const enabled = readBoolean(
    configService,
    'PENDING_REFERENCE_WORKER_ENABLED',
    false,
  );
  const transactionTimeoutMs = readPositiveInteger(
    configService,
    'PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS',
    DEFAULT_TRANSACTION_TIMEOUT_MS,
    MAX_TIMER_DELAY_MS,
  );
  const batchSize = readPositiveInteger(
    configService,
    'PENDING_REFERENCE_WORKER_BATCH_SIZE',
    10,
    MAX_BATCH_SIZE,
  );
  const requiredLeaseMs = LEASE_TRANSACTION_MULTIPLIER * transactionTimeoutMs;
  const options: PendingReferenceWorkerOptions = {
    enabled,
    pollIntervalMs: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_POLL_INTERVAL_MS',
      5_000,
      MAX_TIMER_DELAY_MS,
    ),
    batchSize,
    backoffMinMs: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_BACKOFF_MIN_MS',
      1_000,
      MAX_TIMER_DELAY_MS,
    ),
    backoffMaxMs: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_BACKOFF_MAX_MS',
      300_000,
      MAX_TIMER_DELAY_MS,
    ),
    transactionTimeoutMs,
    shutdownTimeoutMs: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS',
      DEFAULT_SHUTDOWN_TIMEOUT_MS,
      MAX_TIMER_DELAY_MS,
    ),
    maxErrors: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_MAX_ERRORS',
      8,
      MAX_ERRORS_LIMIT,
    ),
    leaseDurationMs: readPositiveInteger(
      configService,
      'PENDING_REFERENCE_WORKER_LEASE_DURATION_MS',
      Math.max(DEFAULT_LEASE_DURATION_MS, requiredLeaseMs + 1),
      MAX_TIMER_DELAY_MS,
    ),
  };

  validatePendingReferenceWorkerOptions(options);

  return options;
}

export function validatePendingReferenceWorkerOptions(
  options: PendingReferenceWorkerOptions,
): void {
  if (options.backoffMinMs > options.backoffMaxMs) {
    throw new Error(
      'PENDING_REFERENCE_WORKER_BACKOFF_MIN_MS must not exceed PENDING_REFERENCE_WORKER_BACKOFF_MAX_MS',
    );
  }

  const requiredLeaseMs =
    LEASE_TRANSACTION_MULTIPLIER * options.transactionTimeoutMs;
  if (
    !Number.isSafeInteger(requiredLeaseMs) ||
    options.leaseDurationMs <= requiredLeaseMs
  ) {
    throw new Error(
      `PENDING_REFERENCE_WORKER_LEASE_DURATION_MS must exceed ${requiredLeaseMs} ms for the claim and execution of a single job`,
    );
  }

  if (options.shutdownTimeoutMs < options.transactionTimeoutMs) {
    throw new Error(
      `PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS must be at least ${options.transactionTimeoutMs} ms to cover an active transaction`,
    );
  }
}

function readBoolean(
  configService: ConfigService,
  key: string,
  fallback: boolean,
): boolean {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }

  switch (value.trim().toLowerCase()) {
    case 'true':
      return true;
    case 'false':
      return false;
    default:
      throw new Error(`${key} must be "true" or "false"`);
  }
}

function readPositiveInteger(
  configService: ConfigService,
  key: string,
  fallback: number,
  maximum: number,
): number {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }

  const normalized = value.trim();
  if (!/^\d+$/.test(normalized)) {
    throw new Error(`${key} must be a positive integer`);
  }

  const parsed = Number(normalized);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > maximum) {
    throw new Error(`${key} must be between 1 and ${maximum}`);
  }

  return parsed;
}
