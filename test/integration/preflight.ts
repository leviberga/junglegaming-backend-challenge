import { resolve } from 'node:path';
import {
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  ListQueuesCommand,
} from '@aws-sdk/client-sqs';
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
  await verifyWagerTransactionQueues(sqsConfig);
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

async function verifyWagerTransactionQueues(
  config: ReturnType<typeof getLocalStackSqsConfig>,
): Promise<void> {
  const client = createLocalStackSqsClient(config);

  try {
    const dlqUrl = (
      await client.send(
        new GetQueueUrlCommand({ QueueName: 'wager-transactions-dlq.fifo' }),
        { abortSignal: AbortSignal.timeout(SERVICE_TIMEOUT_MS) },
      )
    ).QueueUrl;

    if (!dlqUrl) {
      throw new Error('wager-transactions-dlq.fifo is missing from LocalStack');
    }

    const mainUrl = (
      await client.send(
        new GetQueueUrlCommand({ QueueName: 'wager-transactions.fifo' }),
        { abortSignal: AbortSignal.timeout(SERVICE_TIMEOUT_MS) },
      )
    ).QueueUrl;

    if (!mainUrl) {
      throw new Error('wager-transactions.fifo is missing from LocalStack');
    }

    const attributes = await client.send(
      new GetQueueAttributesCommand({
        QueueUrl: mainUrl,
        AttributeNames: ['RedrivePolicy'],
      }),
      { abortSignal: AbortSignal.timeout(SERVICE_TIMEOUT_MS) },
    );

    const redrivePolicy = attributes.Attributes?.RedrivePolicy;

    if (!redrivePolicy) {
      throw new Error('wager-transactions.fifo does not have a RedrivePolicy');
    }

    const policy = JSON.parse(redrivePolicy) as {
      deadLetterTargetArn?: string;
      maxReceiveCount?: number;
    };

    if (
      !policy.deadLetterTargetArn?.endsWith(':wager-transactions-dlq.fifo') ||
      !Number.isSafeInteger(policy.maxReceiveCount) ||
      (policy.maxReceiveCount ?? 0) < 1
    ) {
      throw new Error('wager-transactions.fifo has an invalid RedrivePolicy');
    }
    const configuredMax = process.env.SQS_CONSUMER_MAX_RECEIVE_COUNT;
    if (configuredMax !== undefined) {
      if (
        !/^[1-9]\d*$/.test(configuredMax) ||
        !Number.isSafeInteger(Number(configuredMax))
      ) {
        throw new Error(
          'SQS_CONSUMER_MAX_RECEIVE_COUNT must be a positive integer',
        );
      }
      if (policy.maxReceiveCount !== Number(configuredMax)) {
        throw new Error(
          'LocalStack RedrivePolicy does not match SQS_CONSUMER_MAX_RECEIVE_COUNT',
        );
      }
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

if (
  process.argv[1] &&
  resolve(process.argv[1]) === resolve('test/integration/preflight.ts')
) {
  void main().catch((error: unknown) => {
    const description =
      error instanceof Error
        ? `${error.name}: ${error.message}`
        : String(error);

    console.error(`Integration preflight failed: ${description}`);
    process.exitCode = 1;
  });
}
