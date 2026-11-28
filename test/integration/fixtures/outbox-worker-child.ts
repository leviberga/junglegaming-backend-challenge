import { ConfigService } from '@nestjs/config';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import { createInterface } from 'node:readline';

import { SqsIntegrationEventPublisher } from '../../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
import type { OutboxRepository } from '../../../src/application/ports/repositories/outbox.repository';
import { OutboxPublisherWorker } from '../../../src/application/workers/outbox/outbox-publisher-worker';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from '../../../src/application/workers/outbox/outbox-worker.options';
import { OutboxMessageEntity } from '../../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmOutboxRepository } from '../../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { createLocalStackSqsClient } from '../helpers/localstack-sqs';
import { readIntegrationDatabaseConfig } from '../helpers/integration-database';

const IPC_PREFIX = 'OUTBOX_PROCESS_IPC ';
const PUBLISH_TIMEOUT_MS = 5_000;
const LEASE_MARGIN_MS = 5_000;

const commandReader = createInterface({ input: process.stdin });
const commands: string[] = [];
const commandWaiters: Array<(command: string) => void> = [];

commandReader.on('line', (command) => {
  const waiter = commandWaiters.shift();
  if (waiter) {
    waiter(command);
  } else {
    commands.push(command);
  }
});

async function main(): Promise<void> {
  let orm: MikroORM | undefined;
  let worker: OutboxPublisherWorker | undefined;
  let sqsClient: ReturnType<typeof createLocalStackSqsClient> | undefined;
  let result: Awaited<ReturnType<OutboxPublisherWorker['runOnce']>> | undefined;
  let failure: unknown;

  try {
    const database = readIntegrationDatabaseConfig();
    const queueUrl = requiredEnvironmentValue('SQS_EVENTS_QUEUE_URL');
    const batchSize = readBatchSize();

    orm = await MikroORM.init({
      driver: PostgreSqlDriver,
      host: database.host,
      port: database.port,
      dbName: database.databaseName,
      user: database.user,
      password: database.password,
      entities: [OutboxMessageEntity],
      metadataProvider: ReflectMetadataProvider,
      pool: { min: 1, max: 1 },
    });

    const pidRows = (await orm.em
      .getConnection()
      .execute('SELECT pg_backend_pid() AS pid')) as Array<{ pid: number }>;
    const postgresPid = Number(pidRows[0]?.pid);
    if (!Number.isInteger(postgresPid) || postgresPid < 1) {
      throw new Error('Could not read the PostgreSQL backend PID');
    }

    sqsClient = createLocalStackSqsClient();
    const realRepository = new MikroOrmOutboxRepository(
      orm.em.fork({ clear: true }),
    );
    const heldRepository = createClaimBarrierRepository(realRepository);
    worker = new OutboxPublisherWorker(
      heldRepository,
      new SqsIntegrationEventPublisher(
        sqsClient,
        new ConfigService({ SQS_EVENTS_QUEUE_URL: queueUrl }),
        PUBLISH_TIMEOUT_MS,
        createNativeTimeoutScheduler(),
      ),
      createWorkerOptions(batchSize),
      { now: () => new Date() } satisfies OutboxWorkerClock,
    );

    emit({
      kind: 'ready',
      processId: process.pid,
      postgresPid,
    });

    const command = await nextCommand();
    if (command !== 'run') {
      throw new Error(`Expected run command, received ${command}`);
    }

    result = await worker.runOnce();
  } catch (error) {
    failure = error;
  }

  const cleanupErrors: unknown[] = [];
  try {
    await worker?.stopAndWait();
  } catch (error) {
    cleanupErrors.push(error);
  }
  try {
    sqsClient?.destroy();
  } catch (error) {
    cleanupErrors.push(error);
  }
  try {
    await orm?.close();
  } catch (error) {
    cleanupErrors.push(error);
  }

  commandReader.close();
  process.stdin.pause();

  if (cleanupErrors.length > 0) {
    failure =
      failure === undefined
        ? new AggregateError(
            cleanupErrors,
            'Child worker resource cleanup failed',
          )
        : new AggregateError(
            [failure, ...cleanupErrors],
            'Child worker failed and resource cleanup also failed',
          );
  }

  if (failure !== undefined) {
    emit({
      kind: 'fatal',
      error: describeFailure(failure),
    });
    process.exitCode = 1;
    return;
  }

  if (!result) {
    emit({ kind: 'fatal', error: 'Worker completed without a result' });
    process.exitCode = 1;
    return;
  }

  emit({ kind: 'completed', result });
}

function createClaimBarrierRepository(
  repository: OutboxRepository,
): OutboxRepository {
  return {
    findByEventId: (eventId) => repository.findByEventId(eventId),
    findDueUnpublished: (at, limit) => repository.findDueUnpublished(at, limit),
    async claimDue(limit, leaseDurationMs) {
      const messages = await repository.claimDue(limit, leaseDurationMs);
      emit({
        kind: 'claimed',
        eventIds: messages.map((message) => message.eventId),
        leaseTokens: messages.map((message) => message.leaseToken),
      });

      const command = await nextCommand();
      if (command !== 'release') {
        throw new Error(`Expected release command, received ${command}`);
      }

      return messages;
    },
    markPublished: (id, leaseToken, at) =>
      repository.markPublished(id, leaseToken, at),
    scheduleRetry: (id, leaseToken, at, error, maxBackoffMs) =>
      repository.scheduleRetry(id, leaseToken, at, error, maxBackoffMs),
    save: (message) => repository.save(message),
  };
}

function createWorkerOptions(batchSize: number): OutboxWorkerOptions {
  return {
    enabled: false,
    pollIntervalMs: 1_000,
    batchSize,
    publishTimeoutMs: PUBLISH_TIMEOUT_MS,
    leaseMarginPerMessageMs: LEASE_MARGIN_MS,
    leaseDurationMs: 120_000,
    maxBackoffMs: 30_000,
    shutdownTimeoutMs: PUBLISH_TIMEOUT_MS + 2 * LEASE_MARGIN_MS,
  };
}

function createNativeTimeoutScheduler() {
  return {
    schedule(callback: () => void, delayMs: number) {
      const timeout = setTimeout(callback, delayMs);
      return { cancel: () => clearTimeout(timeout) };
    },
  };
}

function nextCommand(): Promise<string> {
  const command = commands.shift();
  if (command !== undefined) {
    return Promise.resolve(command);
  }

  return new Promise((resolve) => commandWaiters.push(resolve));
}

function emit(message: object): void {
  process.stdout.write(`${IPC_PREFIX}${JSON.stringify(message)}\n`);
}

function readBatchSize(): number {
  const value = Number(requiredEnvironmentValue('OUTBOX_TEST_BATCH_SIZE'));
  if (!Number.isSafeInteger(value) || value < 1 || value > 100) {
    throw new Error('OUTBOX_TEST_BATCH_SIZE must be between 1 and 100');
  }

  return value;
}

function requiredEnvironmentValue(key: string): string {
  const value = process.env[key]?.trim();
  if (!value) {
    throw new Error(`${key} is required by the child worker`);
  }

  return value;
}

function describeFailure(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  if (typeof error === 'string') {
    return error;
  }

  return JSON.stringify(error) ?? 'Unknown child worker failure';
}

void main().catch((error: unknown) => {
  console.error(describeFailure(error));
  commandReader.close();
  process.exitCode = 1;
});
