const DATABASE_NAME_PATTERN = /^[a-z][a-z0-9_]{0,57}_test$/;
const LOCAL_DATABASE_HOSTS = new Set([
  'localhost',
  '127.0.0.1',
  '::1',
  'postgres',
  'host.docker.internal',
]);

export interface IntegrationDatabaseConfig {
  host: string;
  port: number;
  databaseName: string;
  adminDatabaseName: string;
  user: string;
  password: string;
}

export function hasIntegrationEnvironment(
  env: Record<string, string | undefined> = process.env,
): boolean {
  return [
    env.DB_HOST,
    env.DB_PORT,
    env.DB_NAME,
    env.POSTGRES_DB,
    env.DB_USER,
    env.DB_PASSWORD,
    env.INTEGRATION_DB_NAME,
    env.POSTGRES_PORT,
    env.LOCALSTACK_PORT,
    env.SQS_ENDPOINT_URL,
    env.SQS_EVENTS_QUEUE_URL,
    env.SQS_TRANSACTIONS_QUEUE_URL,
    env.SQS_TRANSACTIONS_DLQ_URL,
    env.AWS_ACCESS_KEY_ID,
    env.AWS_SECRET_ACCESS_KEY,
    env.AWS_REGION,
    env.AWS_DEFAULT_REGION,
  ].some((value) => value !== undefined);
}

export function readOptionalIntegrationDatabaseConfig(
  env: Record<string, string | undefined> = process.env,
): IntegrationDatabaseConfig | undefined {
  return hasIntegrationEnvironment(env)
    ? readIntegrationDatabaseConfig(env)
    : undefined;
}

export function readIntegrationDatabaseConfig(
  env: Record<string, string | undefined> = process.env,
): IntegrationDatabaseConfig {
  const host = requiredEnvironmentValue(env, 'DB_HOST');
  if (!LOCAL_DATABASE_HOSTS.has(host.toLowerCase())) {
    throw new Error(
      'DB_HOST must point to a local PostgreSQL service for integration tests',
    );
  }

  const databaseName = requiredEnvironmentValue(env, 'INTEGRATION_DB_NAME');
  const applicationDatabaseName = requiredEnvironmentValue(env, 'DB_NAME');
  const adminDatabaseName = requiredEnvironmentValue(env, 'POSTGRES_DB');

  if (!DATABASE_NAME_PATTERN.test(databaseName)) {
    throw new Error(
      'INTEGRATION_DB_NAME must be a lowercase PostgreSQL database name ending in _test',
    );
  }
  if (
    databaseName === applicationDatabaseName ||
    databaseName === adminDatabaseName
  ) {
    throw new Error(
      'INTEGRATION_DB_NAME must be separate from DB_NAME and POSTGRES_DB',
    );
  }

  const port = Number(requiredEnvironmentValue(env, 'DB_PORT'));
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new Error('DB_PORT must be a valid TCP port');
  }

  return {
    host,
    port,
    databaseName,
    adminDatabaseName,
    user: requiredEnvironmentValue(env, 'DB_USER'),
    password: requiredEnvironmentValue(env, 'DB_PASSWORD'),
  };
}

function requiredEnvironmentValue(
  env: Record<string, string | undefined>,
  key: string,
): string {
  const value = env[key]?.trim();
  if (!value) {
    throw new Error(`${key} is required for integration tests`);
  }

  return value;
}
