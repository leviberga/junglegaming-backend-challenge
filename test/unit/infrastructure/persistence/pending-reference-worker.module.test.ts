import { describe, expect, it } from 'bun:test';
import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import { EntityManager } from '@mikro-orm/postgresql';

import { PendingReferenceWorkerModule } from '../../../../src/infrastructure/persistence/mikro-orm/pending-reference-worker.module';
import { PendingReferenceRecoveryWorker } from '../../../../src/infrastructure/persistence/mikro-orm/pending-reference-recovery.worker';

@Global()
@Module({
  providers: [{ provide: EntityManager, useValue: {} }],
  exports: [EntityManager],
})
class TestDatabaseModule {}

describe('PendingReferenceWorkerModule', () => {
  it('initializes without HTTP or SQS and defaults to disabled', async () => {
    const module = await Test.createTestingModule({
      imports: [TestDatabaseModule, PendingReferenceWorkerModule],
    })
      .overrideProvider(ConfigService)
      .useValue({ get: () => undefined })
      .compile();
    await module.init();
    expect(module.get(PendingReferenceRecoveryWorker)).toBeInstanceOf(
      PendingReferenceRecoveryWorker,
    );
    await module.close();
  });

  it('initializes an enabled worker without an SQS provider', async () => {
    const values: Record<string, string> = {
      PENDING_REFERENCE_WORKER_ENABLED: 'true',
      PENDING_REFERENCE_WORKER_TRANSACTION_TIMEOUT_MS: '10000',
      PENDING_REFERENCE_WORKER_LEASE_DURATION_MS: '30000',
      PENDING_REFERENCE_WORKER_SHUTDOWN_TIMEOUT_MS: '30000',
    };
    const module = await Test.createTestingModule({
      imports: [TestDatabaseModule, PendingReferenceWorkerModule],
    })
      .overrideProvider(ConfigService)
      .useValue({ get: (key: string) => values[key] })
      .compile();
    await module.init();
    expect(module.get(PendingReferenceRecoveryWorker)).toBeInstanceOf(
      PendingReferenceRecoveryWorker,
    );
    await module.close();
  });
});
