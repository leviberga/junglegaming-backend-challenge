export type PendingReferenceClaim = {
  transactionId: string;
  jobId: string;
  revision: number;
};

export type PendingReferenceJobPolicy = {
  leaseDurationMs: number;
  backoffMinMs: number;
  backoffMaxMs: number;
  maxErrors: number;
};

export type PendingReferenceJob = {
  transactionId: string;
  jobId: string;
  enqueuedAt: Date;
  nextAttemptAt: Date;
  expiresAt: Date;
  missingAttempts: number;
  errorAttempts: number;
  revision: number;
  lastAttemptAt: Date | null;
  lastError: string | null;
  status: 'READY' | 'RUNNING' | 'BLOCKED';
  leaseUntil: Date | null;
  blockedReason: string | null;
  blockedAt: Date | null;
};

/** Mutations and locking operations require an active transaction. */
export interface PendingReferenceJobRepository {
  /** The caller must hold the wallet and wager transaction locks, in that order. */
  create(transactionId: string): Promise<void>;
  /** The caller must hold the wallet and wager transaction locks, in that order. */
  remove(transactionId: string): Promise<void>;
  claimNext(
    policy: PendingReferenceJobPolicy,
  ): Promise<
    | { kind: 'claimed'; claim: PendingReferenceClaim }
    | { kind: 'recovered' }
    | null
  >;
  lockClaim(claim: PendingReferenceClaim): Promise<{ expired: boolean } | null>;
  /** The caller must first successfully lock this claim in the same transaction. */
  scheduleMissing(
    claim: PendingReferenceClaim,
    policy: PendingReferenceJobPolicy,
  ): Promise<void>;
  recordFailure(
    claim: PendingReferenceClaim,
    error: string,
    blockImmediately: boolean,
    policy: PendingReferenceJobPolicy,
  ): Promise<boolean>;
  unblock(transactionId: string): Promise<boolean>;
  findByTransactionId(
    transactionId: string,
  ): Promise<PendingReferenceJob | null>;
}
