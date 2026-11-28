import { describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM } from '@mikro-orm/postgresql';
import { ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import mikroOrmConfig from '../../mikro-orm.config';
import { AppModule } from '../../src/app.module';
import { MetricsService } from '../../src/observability/metrics.service';
import { SqsWagerTransactionConsumer } from '../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';
import { OutboxPublisherWorker } from '../../src/application/workers/outbox/outbox-publisher-worker';
import { PendingReferenceRecoveryWorker } from '../../src/infrastructure/persistence/mikro-orm/pending-reference-recovery.worker';
import { readOptionalIntegrationDatabaseConfig } from './helpers/integration-database';
import { ensureIntegrationDatabase } from './preflight';

const config = readOptionalIntegrationDatabaseConfig();

describe.skipIf(!config)('application startup migrations', () => {
  it('applies pending migrations to the configured application database before starting', async () => {
    if (!config) throw new Error('Integration database configuration required');
    const databaseName = `startup_${randomUUID().replace(/-/g, '')}_test`;
    const admin = await MikroORM.init({
      ...mikroOrmConfig,
      host: config.host,
      port: config.port,
      dbName: config.adminDatabaseName,
      user: config.user,
      password: config.password,
    });
    let created = false;
    try {
      await ensureIntegrationDatabase({ ...config, databaseName });
      created = true;
      const orm = await MikroORM.init({
        ...mikroOrmConfig,
        host: config.host,
        port: config.port,
        dbName: databaseName,
        user: config.user,
        password: config.password,
      });
      try {
        expect((await orm.migrator.getPending()).length).toBeGreaterThan(0);
        const command = Bun.spawn([process.execPath, 'run', 'migration:up'], {
          env: { ...process.env, DB_NAME: databaseName },
          stdout: 'pipe',
          stderr: 'pipe',
        });
        const [exitCode, stdout, stderr] = await Promise.all([
          command.exited,
          new Response(command.stdout).text(),
          new Response(command.stderr).text(),
        ]);
        if (exitCode !== 0)
          throw new Error(`Migration command failed: ${stdout}\n${stderr}`);
        expect(await orm.migrator.getPending()).toHaveLength(0);
        const rows = (await orm.em
          .getConnection()
          .execute(
            "SELECT to_regclass('public.wallets') AS wallets, to_regclass('public.wager_pending_reference_jobs') AS jobs",
          )) as Array<{ wallets: string | null; jobs: string | null }>;
        expect(rows[0].wallets).not.toBeNull();
        expect(rows[0].jobs).not.toBeNull();
        const applicationModule = await Test.createTestingModule({
          imports: [AppModule],
        })
          .overrideProvider(ConfigService)
          .useValue(
            new ConfigService({
              ...process.env,
              DB_NAME: databaseName,
              SQS_CONSUMER_ENABLED: 'false',
              OUTBOX_WORKER_ENABLED: 'false',
              PENDING_REFERENCE_WORKER_ENABLED: 'false',
            }),
          )
          .compile();
        const app = applicationModule.createNestApplication();
        try {
          await app.listen(0, '127.0.0.1');
          expect(app.get(MikroORM).config.get('dbName')).toBe(databaseName);
          const response = await fetch(`${await app.getUrl()}/health/ready`);
          expect(response.status).toBe(200);
          const metrics = await fetch(`${await app.getUrl()}/metrics`);
          expect(metrics.status).toBe(200);
          const shared = app.get(MetricsService);
          expect(app.get(SqsWagerTransactionConsumer)['metrics']).toBe(shared);
          expect(app.get(OutboxPublisherWorker)['metrics']).toBe(shared);
          expect(app.get(PendingReferenceRecoveryWorker)['metrics']).toBe(
            shared,
          );
        } finally {
          await app.close();
        }
      } finally {
        await orm.close();
      }
    } finally {
      if (created) {
        await admin.em
          .getConnection()
          .execute(`DROP DATABASE "${databaseName}"`);
      }
      await admin.close();
    }
  }, 60000);
});
