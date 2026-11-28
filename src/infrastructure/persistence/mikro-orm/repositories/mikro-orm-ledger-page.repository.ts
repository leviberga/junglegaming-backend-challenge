import { Inject, Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

interface LedgerPageCursor {
  createdAt: string;
  id: string;
}

interface LedgerPageRow {
  id: string;
  wallet_id: string;
  transaction_id: string;
  direction: 'CREDIT' | 'DEBIT';
  amount: string;
  currency: string;
  balance_before: string;
  balance_after: string;
  created_at: string;
}

@Injectable()
export class MikroOrmLedgerPageRepository {
  constructor(@Inject(EntityManager) private readonly em: EntityManager) {}

  async findPage(walletId: string, limit: number, cursor?: LedgerPageCursor) {
    const rows = (await this.em.getConnection().execute(
      `SELECT id, wallet_id, transaction_id, direction, amount::text, currency,
              balance_before::text, balance_after::text,
              to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at
       FROM wallet_ledger_entries
       WHERE wallet_id = ?
         ${cursor ? 'AND (created_at, id) > (?::timestamptz, ?::uuid)' : ''}
       ORDER BY created_at ASC, id ASC
       LIMIT ?`,
      cursor
        ? [walletId, cursor.createdAt, cursor.id, limit + 1]
        : [walletId, limit + 1],
    )) as LedgerPageRow[];
    const hasMore = rows.length > limit;
    const page = rows.slice(0, limit);
    const last = page[page.length - 1];
    return {
      items: page.map((row) => ({
        id: row.id,
        walletId: row.wallet_id,
        transactionId: row.transaction_id,
        direction: row.direction,
        money: { amount: row.amount, currency: row.currency },
        balanceBefore: { amount: row.balance_before, currency: row.currency },
        balanceAfter: { amount: row.balance_after, currency: row.currency },
        createdAt: row.created_at,
      })),
      next:
        hasMore && last ? { createdAt: last.created_at, id: last.id } : null,
    };
  }
}
