import { ListQueuesCommand } from '@aws-sdk/client-sqs';
import { MikroORM } from '@mikro-orm/postgresql';

import mikroOrmConfig from '../../mikro-orm.config';
import {
  createLocalStackSqsClient,
  getLocalStackSqsConfig,
} from './helpers/localstack-sqs';
import {
  readIntegrationDatabaseConfig,
  type IntegrationDatabaseConfig,
} from './helpers/integration-database';

const SERVICE_TIMEOUT_MS = 5_000;

async function main(): Promise<void> {
  const database = readIntegrationDatabaseConfig();
  const sqsConfig = getLocalStackSqsConfig();

  await verifyLocalStackQueue(sqsConfig);
  await ensureIntegrationDatabase(database);
  await applyMigrations(database);

  console.log(
    `Integration preflight passed (PostgreSQL database: ${database.databaseName}; LocalStack SQS ready).`,
  );
}

export async function ensureIntegrationDatabase(
  database: IntegrationDatabaseConfig,
): Promise<void> {
  const adminOrm = await MikroORM.init({
    ...mikroOrmConfig,
    host: database.host,
    port: database.port,
    dbName: database.adminDatabaseName,
    user: database.user,
    password: database.password,
  });

  try {
    const rows = (await adminOrm.em
      .getConnection()
      .execute('SELECT datname FROM pg_database WHERE datname = ?', [
        database.databaseName,
      ])) as Array<{ datname: string }>;

    if (rows.length === 0) {
      try {
        await adminOrm.em
          .getConnection()
          .execute(`CREATE DATABASE "${database.databaseName}"`);
      } catch (error) {
        if (!isPostgresDuplicateDatabaseError(error)) {
          throw error;
        }
      }
    }
  } finally {
    await adminOrm.close();
  }
}

async function applyMigrations(
  database: IntegrationDatabaseConfig,
): Promise<void> {
  const orm = await MikroORM.init({
    ...mikroOrmConfig,
    host: database.host,
    port: database.port,
    dbName: database.databaseName,
    user: database.user,
    password: database.password,
    migrations: {
      ...mikroOrmConfig.migrations,
      snapshot: false,
    },
  });

  try {
    await orm.migrator.up();
  } finally {
    await orm.close();
  }
}

async function verifyLocalStackQueue(
  config: ReturnType<typeof getLocalStackSqsConfig>,
): Promise<void> {
  const client = createLocalStackSqsClient(config);
  try {
    const response = await client.send(new ListQueuesCommand({}), {
      abortSignal: AbortSignal.timeout(SERVICE_TIMEOUT_MS),
    });
    if (response.$metadata.httpStatusCode !== 200) {
      throw new Error('LocalStack SQS did not confirm service availability');
    }
  } finally {
    client.destroy();
  }
}

export function isPostgresDuplicateDatabaseError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }

  if (
    ('code' in error && error.code === '42P04') ||
    ('sqlState' in error && error.sqlState === '42P04')
  ) {
    return true;
  }

  return (
    'code' in error &&
    error.code === '23505' &&
    'constraint' in error &&
    error.constraint === 'pg_database_datname_index'
  );
}

if (import.meta.main) {
  await main().catch((error: unknown) => {
    const description =
      error instanceof Error
        ? `${error.name}: ${error.message}`
        : String(error);
    console.error(`Integration preflight failed: ${description}`);
    process.exitCode = 1;
  });
}
