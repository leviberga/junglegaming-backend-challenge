import {
  CreateQueueCommand,
  DeleteQueueCommand,
  GetQueueUrlCommand,
  ReceiveMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { randomUUID } from 'node:crypto';

import {
  readOptionalIntegrationDatabaseConfig,
  type IntegrationDatabaseConfig,
} from './integration-database';
import { withCleanupPreservingError } from './with-cleanup-preserving-error';

const QUEUE_OPERATION_TIMEOUT_MS = 5_000;

export interface LocalStackSqsConfig {
  endpoint: string;
  region: string;
  accessKeyId: string;
  secretAccessKey: string;
}

export interface TemporaryFifoQueue {
  client: SQSClient;
  queueUrl: string;
  receiveMessage(timeoutMs: number): Promise<string>;
}

export function readOptionalSqsIntegrationConfig(
  env: Record<string, string | undefined> = process.env,
):
  | { database: IntegrationDatabaseConfig; sqs: LocalStackSqsConfig }
  | undefined {
  const database = readOptionalIntegrationDatabaseConfig(env);
  if (!database) return undefined;

  return { database, sqs: getLocalStackSqsConfig(env) };
}

export function getLocalStackSqsConfig(
  env: Record<string, string | undefined> = process.env,
): LocalStackSqsConfig {
  const endpoint = requiredEnvironmentValue(env, 'SQS_ENDPOINT_URL');
  const region = resolveAwsRegion(env);
  const accessKeyId = requiredEnvironmentValue(env, 'AWS_ACCESS_KEY_ID');
  const secretAccessKey = requiredEnvironmentValue(
    env,
    'AWS_SECRET_ACCESS_KEY',
  );

  if (!region) {
    throw new Error('AWS_REGION or AWS_DEFAULT_REGION is required for tests');
  }

  assertLocalEndpoint(endpoint);

  return { endpoint, region, accessKeyId, secretAccessKey };
}

export function resolveAwsRegion(
  env: Record<string, string | undefined> = process.env,
): string | undefined {
  return env.AWS_REGION?.trim() || env.AWS_DEFAULT_REGION?.trim() || undefined;
}

export function createLocalStackSqsClient(
  config = getLocalStackSqsConfig(),
): SQSClient {
  return new SQSClient({
    region: config.region,
    endpoint: config.endpoint,
    credentials: {
      accessKeyId: config.accessKeyId,
      secretAccessKey: config.secretAccessKey,
    },
    maxAttempts: 1,
  });
}

export async function withTemporaryFifoQueue<T>(
  operation: (queue: TemporaryFifoQueue) => Promise<T>,
): Promise<T> {
  const client = createLocalStackSqsClient();
  const queueName = `it-outbox-${randomUUID()}.fifo`;
  let queueUrl: string | undefined;

  return withCleanupPreservingError(
    `Temporary SQS queue ${queueName}`,
    async () => {
      const created = await client.send(
        new CreateQueueCommand({
          QueueName: queueName,
          Attributes: {
            FifoQueue: 'true',
            ContentBasedDeduplication: 'false',
          },
        }),
        { abortSignal: AbortSignal.timeout(QUEUE_OPERATION_TIMEOUT_MS) },
      );
      queueUrl = created.QueueUrl;

      const response = await client.send(
        new GetQueueUrlCommand({ QueueName: queueName }),
        { abortSignal: AbortSignal.timeout(QUEUE_OPERATION_TIMEOUT_MS) },
      );
      const resolvedQueueUrl = validateQueueUrl(response.QueueUrl, queueName);
      queueUrl = resolvedQueueUrl;

      return operation({
        client,
        queueUrl: resolvedQueueUrl,
        receiveMessage: (timeoutMs) =>
          receiveMessage(client, resolvedQueueUrl, timeoutMs),
      });
    },
    async () => {
      const cleanupErrors: unknown[] = [];
      try {
        const resolvedQueueUrl = await resolveQueueUrlForCleanup(
          queueName,
          queueUrl,
          async (name) => {
            const response = await client.send(
              new GetQueueUrlCommand({ QueueName: name }),
              {
                abortSignal: AbortSignal.timeout(QUEUE_OPERATION_TIMEOUT_MS),
              },
            );
            return response.QueueUrl;
          },
        );
        await client.send(
          new DeleteQueueCommand({ QueueUrl: resolvedQueueUrl }),
          {
            abortSignal: AbortSignal.timeout(QUEUE_OPERATION_TIMEOUT_MS),
          },
        );
      } catch (error) {
        cleanupErrors.push(error);
      }
      try {
        client.destroy();
      } catch (error) {
        cleanupErrors.push(error);
      }

      if (cleanupErrors.length === 1) {
        throw cleanupErrors[0];
      }
      if (cleanupErrors.length > 1) {
        throw new AggregateError(
          cleanupErrors,
          `Failed to clean up temporary SQS queue ${queueName}`,
        );
      }
    },
  );
}

export async function resolveQueueUrlForCleanup(
  queueName: string,
  knownQueueUrl: string | undefined,
  retrieveQueueUrl: (name: string) => Promise<string | undefined>,
): Promise<string> {
  const queueUrl = knownQueueUrl ?? (await retrieveQueueUrl(queueName));
  return validateQueueUrl(queueUrl, queueName);
}

async function receiveMessage(
  client: SQSClient,
  queueUrl: string,
  timeoutMs: number,
): Promise<string> {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) {
    throw new RangeError('SQS receive timeout must be a positive integer');
  }

  const deadline = Date.now() + timeoutMs;

  while (true) {
    const remainingMs = deadline - Date.now();
    if (remainingMs <= 0) {
      throw new Error(
        `Timed out waiting for an SQS message after ${timeoutMs} ms`,
      );
    }

    const response = await client.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: 1,
        WaitTimeSeconds: Math.min(
          20,
          Math.max(1, Math.ceil(remainingMs / 1_000)),
        ),
      }),
      { abortSignal: AbortSignal.timeout(remainingMs) },
    );
    const body = response.Messages?.[0]?.Body;

    if (body !== undefined) {
      return body;
    }
  }
}

function validateQueueUrl(
  queueUrl: string | undefined,
  queueName: string,
): string {
  if (!queueUrl) {
    throw new Error(`LocalStack did not return a URL for ${queueName}`);
  }

  let parsedUrl: URL;

  try {
    parsedUrl = new URL(queueUrl);
  } catch (error) {
    throw new Error(`LocalStack returned an invalid URL for ${queueName}`, {
      cause: error,
    });
  }

  const validProtocol = ['http:', 'https:'].includes(parsedUrl.protocol);
  const validHostname = isLocalHostname(parsedUrl.hostname);
  const validPath = parsedUrl.pathname.endsWith(`/${queueName}`);

  if (!validProtocol || !validHostname || !validPath) {
    throw new Error(
      [
        `LocalStack returned an unexpected queue URL for ${queueName}.`,
        `Protocol: ${parsedUrl.protocol}`,
        `Hostname: ${parsedUrl.hostname}`,
        `Port: ${parsedUrl.port || '(default)'}`,
        `Path: ${parsedUrl.pathname}`,
        `Protocol valid: ${validProtocol}`,
        `Hostname valid: ${validHostname}`,
        `Path valid: ${validPath}`,
      ].join(' '),
    );
  }

  return parsedUrl.toString();
}

function assertLocalEndpoint(endpoint: string): void {
  let parsedEndpoint: URL;
  try {
    parsedEndpoint = new URL(endpoint);
  } catch (error) {
    throw new Error('SQS_ENDPOINT_URL must be a valid LocalStack URL', {
      cause: error,
    });
  }

  if (
    !['http:', 'https:'].includes(parsedEndpoint.protocol) ||
    !isLocalHostname(parsedEndpoint.hostname)
  ) {
    throw new Error(
      'SQS_ENDPOINT_URL must point to a local LocalStack endpoint',
    );
  }
}

function isLocalHostname(hostname: string): boolean {
  const normalized = hostname.toLowerCase();

  return (
    [
      'localhost',
      'localhost.localstack.cloud',
      '127.0.0.1',
      '::1',
      'localstack',
      'host.docker.internal',
    ].includes(normalized) ||
    /^sqs\.[a-z0-9-]+\.localhost\.localstack\.cloud$/.test(normalized)
  );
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
