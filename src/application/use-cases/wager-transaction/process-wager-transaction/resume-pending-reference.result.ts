import type { ProcessWagerTransactionResult } from './process-wager-transaction.result';

export interface ResumePendingReferenceResult {
  kind: 'processed' | 'rejected' | 'still_missing' | 'already_terminal';
  transaction: ProcessWagerTransactionResult;
}
