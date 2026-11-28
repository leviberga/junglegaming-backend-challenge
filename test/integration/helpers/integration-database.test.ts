import { describe, expect, it, spyOn } from 'bun:test';

import {
  readOptionalIntegrationDatabaseConfig,
  readIntegrationDatabaseConfig,
} from './integration-database';
import {
  readOptionalSqsIntegrationConfig,
  resolveAwsRegion,
} from './localstack-sqs';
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

const validIntegrationEnvironment = {
  ...validDatabaseEnvironment,
  SQS_ENDPOINT_URL: 'http://localhost:4566',
  AWS_ACCESS_KEY_ID: 'test',
  AWS_SECRET_ACCESS_KEY: 'test',
  AWS_DEFAULT_REGION: 'us-east-1',
};

describe('integration database configuration', () => {
  it('skips database and SQS integration when no configuration is present', () => {
    expect(readOptionalIntegrationDatabaseConfig({})).toBeUndefined();
    expect(readOptionalSqsIntegrationConfig({})).toBeUndefined();
  });

  it('validates complete database and SQS configuration', () => {
    expect(
      readOptionalIntegrationDatabaseConfig(validDatabaseEnvironment),
    ).toMatchObject({ databaseName: 'wagering_test' });
    expect(
      readOptionalSqsIntegrationConfig(validIntegrationEnvironment),
    ).toMatchObject({
      database: { databaseName: 'wagering_test' },
      sqs: { endpoint: 'http://localhost:4566', region: 'us-east-1' },
    });
  });

  it('rejects partial database or SQS configuration instead of skipping', () => {
    for (const key of [
      'DB_HOST',
      'DB_PORT',
      'DB_NAME',
      'POSTGRES_DB',
      'DB_USER',
      'DB_PASSWORD',
      'INTEGRATION_DB_NAME',
      'POSTGRES_PORT',
      'LOCALSTACK_PORT',
      'SQS_ENDPOINT_URL',
      'SQS_EVENTS_QUEUE_URL',
      'SQS_TRANSACTIONS_QUEUE_URL',
      'SQS_TRANSACTIONS_DLQ_URL',
      'AWS_ACCESS_KEY_ID',
      'AWS_SECRET_ACCESS_KEY',
      'AWS_REGION',
      'AWS_DEFAULT_REGION',
    ]) {
      expect(() =>
        readOptionalIntegrationDatabaseConfig({ [key]: 'set' }),
      ).toThrow();
    }

    expect(() =>
      readOptionalIntegrationDatabaseConfig({ DB_HOST: 'localhost' }),
    ).toThrow('INTEGRATION_DB_NAME is required');
    expect(() =>
      readOptionalIntegrationDatabaseConfig({
        SQS_ENDPOINT_URL: 'http://localhost:4566',
      }),
    ).toThrow('DB_HOST is required');
    expect(() =>
      readOptionalIntegrationDatabaseConfig({ DB_HOST: '' }),
    ).toThrow('DB_HOST is required');
    expect(() =>
      readOptionalSqsIntegrationConfig(validDatabaseEnvironment),
    ).toThrow('SQS_ENDPOINT_URL is required');
    expect(() =>
      readOptionalSqsIntegrationConfig({
        ...validIntegrationEnvironment,
        AWS_SECRET_ACCESS_KEY: undefined,
      }),
    ).toThrow('AWS_SECRET_ACCESS_KEY is required');
    expect(() =>
      readOptionalSqsIntegrationConfig({
        ...validIntegrationEnvironment,
        AWS_DEFAULT_REGION: undefined,
      }),
    ).toThrow('AWS_REGION or AWS_DEFAULT_REGION is required');
  });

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
      readOptionalSqsIntegrationConfig({
        ...validIntegrationEnvironment,
        DB_NAME: 'wagering_test',
      }),
    ).toThrow('separate from DB_NAME and POSTGRES_DB');
    expect(() =>
      readOptionalIntegrationDatabaseConfig({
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
