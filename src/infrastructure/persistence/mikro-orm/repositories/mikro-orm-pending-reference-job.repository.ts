import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

import type {
  PendingReferenceClaim,
  PendingReferenceJob,
  PendingReferenceJobPolicy,
  PendingReferenceJobRepository,
} from '../../../../application/ports/repositories/pending-reference-job.repository';

type Transaction = NonNullable<
  ReturnType<EntityManager['getTransactionContext']>
>;
type JobRow = {
  transaction_id: string;
  job_id: string;
  enqueued_at: Date | string;
  next_attempt_at: Date | string;
  expires_at: Date | string;
  missing_attempts: number;
  error_attempts: number;
  revision: number;
  last_attempt_at: Date | string | null;
  last_error: string | null;
  status: PendingReferenceJob['status'];
  lease_until: Date | string | null;
  blocked_reason: string | null;
  blocked_at: Date | string | null;
};

@Injectable()
export class MikroOrmPendingReferenceJobRepository implements PendingReferenceJobRepository {
  constructor(@Inject(EntityManager) private readonly em: EntityManager) {}

  async create(transactionId: string): Promise<void> {
    const tx = this.transaction();
    const rows = await this.query<{ transaction_id: string }>(
      `WITH now_value AS MATERIALIZED (SELECT clock_timestamp() AS now)
       INSERT INTO wager_pending_reference_jobs
         (transaction_id, enqueued_at, next_attempt_at, expires_at, status, blocked_reason, blocked_at)
       SELECT t.id, n.now, n.now, n.now + interval '24 hours',
              CASE WHEN c.transaction_id IS NULL THEN 'BLOCKED' ELSE 'READY' END,
              CASE WHEN c.transaction_id IS NULL THEN 'MISSING_PENDING_REFERENCE_CONTEXT' ELSE NULL END,
              CASE WHEN c.transaction_id IS NULL THEN n.now ELSE NULL END
       FROM wager_transactions t CROSS JOIN now_value n
       LEFT JOIN wager_pending_reference_contexts c ON c.transaction_id = t.id
       WHERE t.id = ? AND t.status = 'PENDING_REFERENCE'
       RETURNING transaction_id`,
      [transactionId],
      tx,
    );
    if (!rows.length)
      throw new Error('Pending reference job requires a pending transaction');
  }

  async remove(transactionId: string): Promise<void> {
    const tx = this.transaction();
    await this.query(
      'DELETE FROM wager_pending_reference_jobs WHERE transaction_id = ? RETURNING transaction_id',
      [transactionId],
      tx,
    );
  }

  async claimNext(
    policy: PendingReferenceJobPolicy,
  ): Promise<
    | { kind: 'claimed'; claim: PendingReferenceClaim }
    | { kind: 'recovered' }
    | null
  > {
    validatePolicy(policy);
    const tx = this.transaction();
    const skipped: string[] = [];
    for (;;) {
      const candidates = await this.query<{ transaction_id: string }>(
        `SELECT t.id AS transaction_id
         FROM wallets w
         JOIN wager_transactions t ON t.wallet_id = w.id
         JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id
         WHERE ${skipped.length ? `t.id NOT IN (${skipped.map(() => '?').join(', ')}) AND` : ''}
           ((j.status = 'READY' AND j.next_attempt_at <= clock_timestamp())
             OR (j.status = 'RUNNING' AND j.lease_until <= clock_timestamp()))
         ORDER BY CASE WHEN j.status = 'READY' THEN j.next_attempt_at ELSE j.lease_until END, t.id
         LIMIT 1 FOR UPDATE OF w SKIP LOCKED`,
        skipped,
        tx,
      );
      const id = candidates[0]?.transaction_id;
      if (!id) return null;
      skipped.push(id);
      const wager = await this.query<{ status: string }>(
        'SELECT status FROM wager_transactions WHERE id = ? FOR UPDATE',
        [id],
        tx,
      );
      const jobs = await this.query<{ status: string; eligible: boolean }>(
        `SELECT status, ((status = 'READY' AND next_attempt_at <= clock_timestamp())
          OR (status = 'RUNNING' AND lease_until <= clock_timestamp())) AS eligible
         FROM wager_pending_reference_jobs WHERE transaction_id = ? FOR UPDATE`,
        [id],
        tx,
      );
      const job = jobs[0];
      if (!wager[0] || !job) continue;
      if (wager[0].status !== 'PENDING_REFERENCE') {
        await this.query(
          'DELETE FROM wager_pending_reference_jobs WHERE transaction_id = ? RETURNING transaction_id',
          [id],
          tx,
        );
        return { kind: 'recovered' };
      }
      if (!job.eligible) continue;
      if (job.status === 'RUNNING') {
        if (
          await this.updateFailure(id, null, 'Lease expired', false, policy, tx)
        ) {
          return { kind: 'recovered' };
        }
        continue;
      }
      const claimed = await this.query<{ job_id: string; revision: number }>(
        `WITH now_value AS MATERIALIZED (SELECT clock_timestamp() AS now)
         UPDATE wager_pending_reference_jobs j
         SET status = 'RUNNING', lease_until = n.now + ? * interval '1 millisecond',
             revision = j.revision + 1, last_attempt_at = n.now
         FROM now_value n WHERE j.transaction_id = ? AND j.status = 'READY'
           AND j.next_attempt_at <= n.now
         RETURNING j.job_id, j.revision`,
        [policy.leaseDurationMs, id],
        tx,
      );
      if (claimed[0]) {
        return {
          kind: 'claimed',
          claim: {
            transactionId: id,
            jobId: claimed[0].job_id,
            revision: claimed[0].revision,
          },
        };
      }
    }
  }

  async lockClaim(
    claim: PendingReferenceClaim,
  ): Promise<{ expired: boolean } | null> {
    const tx = this.transaction();
    if (!(await this.lockRows(claim.transactionId, tx))) return null;
    const rows = await this.query<{ expired: boolean }>(
      `SELECT j.expires_at <= clock_timestamp() AS expired
       FROM wager_pending_reference_jobs j JOIN wager_transactions t ON t.id = j.transaction_id
       WHERE j.transaction_id = ? AND t.status = 'PENDING_REFERENCE'
         AND j.status = 'RUNNING' AND j.job_id = ? AND j.revision = ?
         AND j.lease_until > clock_timestamp()`,
      [claim.transactionId, claim.jobId, claim.revision],
      tx,
    );
    return rows[0] ?? null;
  }

  async scheduleMissing(
    claim: PendingReferenceClaim,
    policy: PendingReferenceJobPolicy,
  ): Promise<void> {
    validatePolicy(policy);
    const tx = this.transaction();
    const rows = await this.query<{ transaction_id: string }>(
      `WITH now_value AS MATERIALIZED (SELECT clock_timestamp() AS now)
       UPDATE wager_pending_reference_jobs j
       SET missing_attempts = j.missing_attempts + 1, error_attempts = 0, last_error = NULL,
           status = 'READY', lease_until = NULL, revision = j.revision + 1,
           next_attempt_at = LEAST(j.expires_at, n.now +
             LEAST(?::numeric, ?::numeric * power(2::numeric, LEAST(j.missing_attempts, 30))) * interval '1 millisecond')
       FROM now_value n, wager_transactions t
       WHERE j.transaction_id = ? AND t.id = j.transaction_id AND t.status = 'PENDING_REFERENCE'
         AND j.status = 'RUNNING' AND j.job_id = ? AND j.revision = ?
       RETURNING j.transaction_id`,
      [
        policy.backoffMaxMs,
        policy.backoffMinMs,
        claim.transactionId,
        claim.jobId,
        claim.revision,
      ],
      tx,
    );
    if (!rows.length)
      throw new Error('Pending reference claim is stale or expired');
  }

  async recordFailure(
    claim: PendingReferenceClaim,
    error: string,
    blockImmediately: boolean,
    policy: PendingReferenceJobPolicy,
  ): Promise<boolean> {
    validatePolicy(policy);
    const tx = this.transaction();
    if (!(await this.lockRows(claim.transactionId, tx))) return false;
    return this.updateFailure(
      claim.transactionId,
      claim,
      error,
      blockImmediately,
      policy,
      tx,
    );
  }

  async unblock(transactionId: string): Promise<boolean> {
    const tx = this.transaction();
    if (!(await this.lockRows(transactionId, tx))) return false;
    const jobs = await this.query<{ status: string; wager_status: string }>(
      `SELECT j.status, t.status AS wager_status FROM wager_pending_reference_jobs j
       JOIN wager_transactions t ON t.id = j.transaction_id WHERE j.transaction_id = ?`,
      [transactionId],
      tx,
    );
    if (
      !jobs[0] ||
      jobs[0].status !== 'BLOCKED' ||
      jobs[0].wager_status !== 'PENDING_REFERENCE'
    )
      return false;
    const context = await this.query<{ transaction_id: string }>(
      'SELECT transaction_id FROM wager_pending_reference_contexts WHERE transaction_id = ? FOR KEY SHARE',
      [transactionId],
      tx,
    );
    if (!context.length) throw new Error('MISSING_PENDING_REFERENCE_CONTEXT');
    const rows = await this.query<{ transaction_id: string }>(
      `WITH now_value AS MATERIALIZED (SELECT clock_timestamp() AS now)
       UPDATE wager_pending_reference_jobs j SET status = 'READY', blocked_reason = NULL,
         blocked_at = NULL, expires_at = n.now + interval '24 hours', next_attempt_at = n.now,
         error_attempts = 0, revision = j.revision + 1
       FROM now_value n WHERE j.transaction_id = ? AND j.status = 'BLOCKED'
       RETURNING j.transaction_id`,
      [transactionId],
      tx,
    );
    return rows.length === 1;
  }

  async findByTransactionId(
    transactionId: string,
  ): Promise<PendingReferenceJob | null> {
    const rows = await this.query<JobRow>(
      'SELECT * FROM wager_pending_reference_jobs WHERE transaction_id = ?',
      [transactionId],
      this.em.getTransactionContext(),
    );
    const row = rows[0];
    if (!row) return null;
    return {
      transactionId: row.transaction_id,
      jobId: row.job_id,
      enqueuedAt: date(row.enqueued_at),
      nextAttemptAt: date(row.next_attempt_at),
      expiresAt: date(row.expires_at),
      missingAttempts: row.missing_attempts,
      errorAttempts: row.error_attempts,
      revision: row.revision,
      lastAttemptAt: nullableDate(row.last_attempt_at),
      lastError: row.last_error,
      status: row.status,
      leaseUntil: nullableDate(row.lease_until),
      blockedReason: row.blocked_reason,
      blockedAt: nullableDate(row.blocked_at),
    };
  }

  private transaction(): Transaction {
    const tx = this.em.getTransactionContext();
    if (!tx)
      throw new Error('Pending reference job operation requires a transaction');
    return tx;
  }

  private async query<T>(
    sql: string,
    parameters: unknown[],
    tx?: Transaction,
  ): Promise<T[]> {
    return (await this.em
      .getConnection()
      .execute(sql, parameters, 'all', tx)) as T[];
  }

  private async lockRows(id: string, tx: Transaction): Promise<boolean> {
    const wallets = await this.query<{ wallet_id: string }>(
      'SELECT wallet_id FROM wager_transactions WHERE id = ?',
      [id],
      tx,
    );
    if (!wallets[0]) return false;
    const lockedWallet = await this.query<{ id: string }>(
      'SELECT id FROM wallets WHERE id = ? FOR UPDATE',
      [wallets[0].wallet_id],
      tx,
    );
    if (!lockedWallet.length) return false;
    const wager = await this.query<{ id: string }>(
      'SELECT id FROM wager_transactions WHERE id = ? AND wallet_id = ? FOR UPDATE',
      [id, wallets[0].wallet_id],
      tx,
    );
    if (!wager.length) return false;
    const job = await this.query<{ transaction_id: string }>(
      'SELECT transaction_id FROM wager_pending_reference_jobs WHERE transaction_id = ? FOR UPDATE',
      [id],
      tx,
    );
    return job.length === 1;
  }

  private async updateFailure(
    id: string,
    claim: PendingReferenceClaim | null,
    error: string,
    immediately: boolean,
    policy: PendingReferenceJobPolicy,
    tx: Transaction,
  ): Promise<boolean> {
    const rows = await this.query<{ transaction_id: string }>(
      `WITH now_value AS MATERIALIZED (SELECT clock_timestamp() AS now)
       UPDATE wager_pending_reference_jobs j
       SET error_attempts = j.error_attempts + 1, revision = j.revision + 1,
           last_error = ?, lease_until = NULL,
           status = CASE WHEN ? OR j.error_attempts + 1 >= ? THEN 'BLOCKED' ELSE 'READY' END,
           blocked_reason = CASE WHEN ? THEN ?
             WHEN j.error_attempts + 1 >= ? THEN 'MAX_ERRORS' ELSE NULL END,
           blocked_at = CASE WHEN ? OR j.error_attempts + 1 >= ? THEN n.now ELSE NULL END,
           next_attempt_at = CASE WHEN ? OR j.error_attempts + 1 >= ? THEN j.next_attempt_at
             ELSE n.now + LEAST(?::numeric, ?::numeric * power(2::numeric, LEAST(j.error_attempts, 30))) * interval '1 millisecond' END
       FROM now_value n, wager_transactions t
       WHERE j.transaction_id = ? AND t.id = j.transaction_id AND t.status = 'PENDING_REFERENCE'
         AND j.status = 'RUNNING'
         AND (?::uuid IS NULL OR (j.job_id = ?::uuid AND j.revision = ?))
         AND (?::uuid IS NOT NULL OR j.lease_until <= n.now)
       RETURNING j.transaction_id`,
      [
        error,
        immediately,
        policy.maxErrors,
        immediately,
        error,
        policy.maxErrors,
        immediately,
        policy.maxErrors,
        immediately,
        policy.maxErrors,
        policy.backoffMaxMs,
        policy.backoffMinMs,
        id,
        claim?.jobId ?? null,
        claim?.jobId ?? null,
        claim?.revision ?? null,
        claim?.jobId ?? null,
      ],
      tx,
    );
    return rows.length === 1;
  }
}

function validatePolicy(policy: PendingReferenceJobPolicy): void {
  for (const value of [
    policy.leaseDurationMs,
    policy.backoffMinMs,
    policy.backoffMaxMs,
    policy.maxErrors,
  ]) {
    if (!Number.isSafeInteger(value) || value < 1)
      throw new RangeError(
        'Pending reference job policy values must be positive safe integers',
      );
  }
  if (policy.backoffMinMs > policy.backoffMaxMs)
    throw new RangeError('Minimum backoff exceeds maximum backoff');
  if (policy.maxErrors > 2147483647)
    throw new RangeError('Maximum errors exceeds the database counter limit');
}

function date(value: Date | string): Date {
  const result = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(result.getTime()))
    throw new Error('PostgreSQL returned an invalid timestamp');
  return result;
}

function nullableDate(value: Date | string | null): Date | null {
  return value === null ? null : date(value);
}
