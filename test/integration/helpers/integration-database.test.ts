import { describe, expect, it, spyOn } from 'bun:test';

import {
  hasIntegrationDatabaseEnvironment,
  readIntegrationDatabaseConfig,
} from './integration-database';
import { resolveAwsRegion } from './localstack-sqs';
import { withCleanupPreservingError } from './with-cleanup-preserving-error';

const validDatabaseEnvironment: Record<string, string | undefined> = {
  DB_HOST: 'localhost',
  DB_PORT: '5432',
  DB_NAME: 'wagering',
  POSTGRES_DB: 'postgres',
  DB_USER: 'postgres',
  DB_PASSWORD: 'postgres',
  INTEGRATION_DB_NAME: 'wagering_test',
};

describe('integration database configuration', () => {
  it('requires INTEGRATION_DB_NAME', () => {
    expect(() =>
      readIntegrationDatabaseConfig({
        ...validDatabaseEnvironment,
        INTEGRATION_DB_NAME: undefined,
      }),
    ).toThrow('INTEGRATION_DB_NAME is required');
  });

  it('requires a database name ending in _test', () => {
    expect(() =>
      readIntegrationDatabaseConfig({
        ...validDatabaseEnvironment,
        INTEGRATION_DB_NAME: 'wagering_integration',
      }),
    ).toThrow('ending in _test');
  });

  it('rejects the application database name', () => {
    expect(() =>
      readIntegrationDatabaseConfig({
        ...validDatabaseEnvironment,
        DB_NAME: 'wagering_test',
      }),
    ).toThrow('separate from DB_NAME and POSTGRES_DB');
  });

  it('rejects the PostgreSQL administrative database name', () => {
    expect(() =>
      readIntegrationDatabaseConfig({
        ...validDatabaseEnvironment,
        POSTGRES_DB: 'wagering_test',
      }),
    ).toThrow('separate from DB_NAME and POSTGRES_DB');
  });

  it('uses the validated integration database as the effective target', () => {
    expect(
      readIntegrationDatabaseConfig(validDatabaseEnvironment),
    ).toMatchObject({
      host: 'localhost',
      port: 5432,
      databaseName: 'wagering_test',
    });
  });

  it('recognizes partial database configuration so it cannot silently skip', () => {
    expect(
      hasIntegrationDatabaseEnvironment({
        DB_HOST: 'localhost',
      }),
    ).toBe(true);
    expect(hasIntegrationDatabaseEnvironment({})).toBe(false);
  });
});

describe('AWS region resolution', () => {
  it('uses AWS_DEFAULT_REGION when AWS_REGION is empty', () => {
    expect(
      resolveAwsRegion({
        AWS_REGION: '',
        AWS_DEFAULT_REGION: 'us-east-1',
      }),
    ).toBe('us-east-1');
  });
});

describe('integration resource cleanup', () => {
  it('fails with the cleanup error when the operation succeeded', async () => {
    const cleanupError = new Error('cleanup failed');

    const error = await getRejectedError(
      withCleanupPreservingError(
        'test resource',
        async () => 'result',
        async () => {
          throw cleanupError;
        },
      ),
    );
    expect(error).toBe(cleanupError);
  });

  it('preserves the operation error and logs a cleanup failure', async () => {
    const operationError = new Error('operation failed');
    const cleanupError = new Error('cleanup failed');
    const errorLog = spyOn(console, 'error').mockImplementation(() => {});

    try {
      const error = await getRejectedError(
        withCleanupPreservingError(
          'test resource',
          async () => {
            throw operationError;
          },
          async () => {
            throw cleanupError;
          },
        ),
      );
      expect(error).toBe(operationError);
      expect(errorLog).toHaveBeenCalledWith(
        'test resource cleanup failed',
        cleanupError,
      );
    } finally {
      errorLog.mockRestore();
    }
  });
});

async function getRejectedError(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (error) {
    return error;
  }

  throw new Error('Expected the operation to reject');
}
