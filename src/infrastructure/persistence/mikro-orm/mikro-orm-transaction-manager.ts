import { Inject, Injectable } from '@nestjs/common';
import { TransactionPropagation } from '@mikro-orm/core';
import { EntityManager } from '@mikro-orm/postgresql';

import type { TransactionManager } from '../../../application/ports/transaction-manager';

@Injectable()
export class MikroOrmTransactionManager implements TransactionManager {
  constructor(
    @Inject(EntityManager)
    private readonly em: EntityManager,
  ) {}

  async runInTransaction<T>(operation: () => Promise<T>): Promise<T> {
    return this.em.transactional(async () => operation(), { clear: true });
  }

  async runInTransactionOrJoin<T>(operation: () => Promise<T>): Promise<T> {
    return this.em.transactional(async () => operation(), {
      clear: true,
      propagation: TransactionPropagation.REQUIRED,
    });
  }

  async flush(): Promise<void> {
    if (!this.em.isInTransaction()) {
      throw new Error('Cannot flush outside a transaction');
    }

    await this.em.flush();
  }
}
