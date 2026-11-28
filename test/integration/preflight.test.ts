import { DriverException } from '@mikro-orm/core';
import { describe, expect, it } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { MikroORM } from '@mikro-orm/postgresql';

import mikroOrmConfig from '../../mikro-orm.config';
import {
  ensureIntegrationDatabase,
  isPostgresDuplicateDatabaseError,
} from './preflight';
import {
  hasIntegrationDatabaseEnvironment,
  readIntegrationDatabaseConfig,
  type IntegrationDatabaseConfig,
} from './helpers/integration-database';
import { withCleanupPreservingError } from './helpers/with-cleanup-preserving-error';

const databaseConfig = hasIntegrationDatabaseEnvironment()
  ? readIntegrationDatabaseConfig()
  : undefined;

describe('integration database creation preflight', () => {
  it('recognizes PostgreSQL duplicate-database errors from concurrent creation', () => {
    const error = new DriverException(
      Object.assign(new Error('database already exists'), { code: '42P04' }),
    );

    expect(isPostgresDuplicateDatabaseError(error)).toBe(true);
    expect(isPostgresDuplicateDatabaseError({ sqlState: '42P04' })).toBe(true);
    expect(
      isPostgresDuplicateDatabaseError({
        code: '23505',
        constraint: 'pg_database_datname_index',
      }),
    ).toBe(true);
  });

  it('does not suppress unrelated database errors', () => {
    expect(isPostgresDuplicateDatabaseError({ code: '42501' })).toBe(false);
    expect(
      isPostgresDuplicateDatabaseError({
        code: '23505',
        constraint: 'some_other_unique_constraint',
      }),
    ).toBe(false);
    expect(
      isPostgresDuplicateDatabaseError(new Error('connection failed')),
    ).toBe(false);
  });
});

describe.skipIf(!databaseConfig)(
  'concurrent integration database creation',
  () => {
    it('allows simultaneous preflights to create the same database', async () => {
      if (!databaseConfig) {
        throw new Error('Integration database configuration is required');
      }

      const databaseName = `it_preflight_${randomUUID().replaceAll('-', '')}_test`;
      const database = { ...databaseConfig, databaseName };

      await withCleanupPreservingError(
        'Concurrent integration database creation test',
        async () => {
          const results = await Promise.allSettled([
            ensureIntegrationDatabase(database),
            ensureIntegrationDatabase(database),
          ]);
          const failedResult = results.find(
            (result) => result.status === 'rejected',
          );
          if (failedResult?.status === 'rejected') {
            throw failedResult.reason;
          }

          const adminOrm = await createAdminOrm(databaseConfig);
          try {
            const rows = await adminOrm.em
              .getConnection()
              .execute('SELECT datname FROM pg_database WHERE datname = ?', [
                databaseName,
              ]);
            expect(rows).toHaveLength(1);
          } finally {
            await adminOrm.close();
          }
        },
        async () => {
          const adminOrm = await createAdminOrm(databaseConfig);
          const cleanupErrors: unknown[] = [];
          try {
            await adminOrm.em
              .getConnection()
              .execute(`DROP DATABASE IF EXISTS "${databaseName}"`);
          } catch (error) {
            cleanupErrors.push(error);
          }
          try {
            await adminOrm.close();
          } catch (error) {
            cleanupErrors.push(error);
          }
          if (cleanupErrors.length === 1) {
            throw cleanupErrors[0];
          }
          if (cleanupErrors.length > 1) {
            throw new AggregateError(
              cleanupErrors,
              'Failed to remove concurrent database test fixture',
            );
          }
        },
      );
    });
  },
);

async function createAdminOrm(
  database: IntegrationDatabaseConfig,
): Promise<MikroORM> {
  return MikroORM.init({
    ...mikroOrmConfig,
    host: database.host,
    port: database.port,
    dbName: database.adminDatabaseName,
    user: database.user,
    password: database.password,
  });
}
