import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { ConfigService } from '@nestjs/config';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import { createHash, randomUUID } from 'node:crypto';
import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import type { SQSClient } from '@aws-sdk/client-sqs';

import type { OutboxRepository } from '../../src/application/ports/repositories/outbox.repository';
import { persistIntegrationEvent } from '../../src/application/events/persist-integration-event';
import { createEventContext } from '../../src/application/events/create-event-context';
import { OutboxPublisherWorker } from '../../src/application/workers/outbox/outbox-publisher-worker';
import type {
  OutboxWorkerClock,
  OutboxWorkerOptions,
} from '../../src/application/workers/outbox/outbox-worker.options';
import { Money } from '../../src/domain/shared/value-objects/money';
import { WalletBalanceChanged } from '../../src/domain/messaging/events/wallet-balance-changed.event';
import { Wallet } from '../../src/domain/wallet/wallet';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { MikroOrmInboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { snapshotJsonObject } from '../../src/domain/messaging/json-object';
import { SqsIntegrationEventPublisher } from '../../src/infrastructure/messaging/sqs/sqs-integration-event-publisher';
import {
  readOptionalSqsIntegrationConfig,
  withTemporaryFifoQueue,
} from './helpers/localstack-sqs';
import { OutboxWorkerProcess } from './helpers/outbox-worker-process';
import { withCleanupPreservingError } from './helpers/with-cleanup-preserving-error';

const PUBLISH_TIMEOUT_MS = 5_000;
const LEASE_MARGIN_MS = 5_000;
const integrationConfig = readOptionalSqsIntegrationConfig();
const databaseConfig = integrationConfig?.database;
let integrationOrm: MikroORM | undefined;

interface OutboxStateRow {
  event_id: string;
  published_at: Date | string | null;
  lease_token: string | null;
  lease_until: Date | string | null;
  attempts: number;
  next_attempt_at: Date | string;
  last_error: string | null;
  retry_in_future?: boolean;
}

describe.skipIf(!integrationConfig)(
  'Outbox publisher failure and recovery integration',
  () => {
    let orm: MikroORM;

    beforeAll(async () => {
      if (!databaseConfig) {
        throw new Error('Integration database configuration is required');
      }

      orm = await MikroORM.init({
        driver: PostgreSqlDriver,
        host: databaseConfig.host,
        port: databaseConfig.port,
        dbName: databaseConfig.databaseName,
        user: databaseConfig.user,
        password: databaseConfig.password,
        entities: [OutboxMessageEntity],
        metadataProvider: ReflectMetadataProvider,
      });
      integrationOrm = orm;
    });

    afterAll(async () => {
      if (orm) {
        await orm.close();
      }
      integrationOrm = undefined;
    });

    it('persists retry after a real LocalStack send failure and publishes when due', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const event = createWalletBalanceEvent();
        const missingQueueUrl = queueUrlForMissingSibling(
          queue.queueUrl,
          `it-missing-${randomUUID()}.fifo`,
        );
        const workers: OutboxPublisherWorker[] = [];

        await withCleanupPreservingError(
          'Outbox SQS retry integration test',
          async () => {
            await persistEvents([event]);

            const failedWorker = createWorker(
              new MikroOrmOutboxRepository(orm.em.fork({ clear: true })),
              queue.client,
              missingQueueUrl,
            );
            workers.push(failedWorker);

            const failedCycle = await failedWorker.runOnce();
            expect(failedCycle).toMatchObject({
              claimed: 1,
              published: 0,
              confirmed: 0,
              publicationFailures: 1,
              retryScheduled: 1,
            });

            const stateAfterFailure = await findOutboxState(
              event.eventId,
              true,
            );
            expect(stateAfterFailure.attempts).toBe(1);
            expect(stateAfterFailure.last_error).toBeTruthy();
            expect(stateAfterFailure.retry_in_future).toBe(true);
            expect(stateAfterFailure.lease_token).toBeNull();
            expect(stateAfterFailure.lease_until).toBeNull();
            expect(stateAfterFailure.published_at).toBeNull();

            await orm.em.getConnection().execute(
              `UPDATE outbox_messages
               SET next_attempt_at = clock_timestamp() - INTERVAL '1 second'
               WHERE event_id = ? AND published_at IS NULL`,
              [event.eventId],
            );

            const retryWorker = createWorker(
              new MikroOrmOutboxRepository(orm.em.fork({ clear: true })),
              queue.client,
              queue.queueUrl,
            );
            workers.push(retryWorker);

            const retryCycle = await retryWorker.runOnce();
            expect(retryCycle).toMatchObject({
              claimed: 1,
              published: 1,
              confirmed: 1,
              publicationFailures: 0,
              retryScheduled: 0,
            });

            const received = JSON.parse(await queue.receiveMessage(10_000)) as {
              eventId: string;
            };
            expect(received.eventId).toBe(event.eventId);

            const finalState = await findOutboxState(event.eventId);
            expect(finalState.attempts).toBe(1);
            expect(finalState.published_at).not.toBeNull();
            expect(finalState.lease_token).toBeNull();
            expect(finalState.lease_until).toBeNull();
            expect(finalState.last_error).toBeTruthy();
          },
          async () => {
            await cleanupOutboxTestResources([event.eventId], workers);
          },
        );
      });
    });

    it('recovers after SQS accepts a message but markPublished fails', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const event = createWalletBalanceEvent();
        const workers: OutboxPublisherWorker[] = [];

        await withCleanupPreservingError(
          'Outbox post-acceptance failure integration test',
          async () => {
            await persistEvents([event]);

            const realRepository = new MikroOrmOutboxRepository(
              orm.em.fork({ clear: true }),
            );
            const failingRepository = failMarkPublished(realRepository);
            const firstWorker = createWorker(
              failingRepository,
              queue.client,
              queue.queueUrl,
            );
            workers.push(firstWorker);

            const firstCycle = await firstWorker.runOnce();
            expect(firstCycle).toMatchObject({
              claimed: 1,
              published: 1,
              confirmed: 0,
              confirmationErrors: 1,
            });

            const firstDelivery = JSON.parse(
              await queue.receiveMessage(10_000),
            ) as { eventId: string };
            expect(firstDelivery.eventId).toBe(event.eventId);

            const unconfirmedState = await findOutboxState(event.eventId);
            expect(unconfirmedState.event_id).toBe(event.eventId);
            expect(unconfirmedState.published_at).toBeNull();
            expect(unconfirmedState.lease_token).toBeTruthy();
            expect(unconfirmedState.lease_until).not.toBeNull();

            await orm.em.getConnection().execute(
              `UPDATE outbox_messages
               SET lease_until = clock_timestamp() - INTERVAL '1 second',
                   next_attempt_at = clock_timestamp() - INTERVAL '1 second'
               WHERE event_id = ? AND published_at IS NULL`,
              [event.eventId],
            );

            const recoveredWorker = createWorker(
              new MikroOrmOutboxRepository(orm.em.fork({ clear: true })),
              queue.client,
              queue.queueUrl,
            );
            workers.push(recoveredWorker);

            const recoveredCycle = await recoveredWorker.runOnce();
            expect(recoveredCycle).toMatchObject({
              claimed: 1,
              published: 1,
              confirmed: 1,
              publicationFailures: 0,
            });

            const recoveredState = await findOutboxState(event.eventId);
            expect(recoveredState.event_id).toBe(event.eventId);
            expect(recoveredState.published_at).not.toBeNull();
            expect(recoveredState.lease_token).toBeNull();
            expect(recoveredState.lease_until).toBeNull();
          },
          async () => {
            await cleanupOutboxTestResources([event.eventId], workers);
          },
        );
      });
    });

    it('lets a downstream consumer deduplicate two deliveries of a published event', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const event = createWalletBalanceEvent();
        const consumerName = `acceptance-downstream-${randomUUID()}`;
        const table = `acceptance_downstream_${randomUUID().replace(/-/g, '')}`;
        let tableCreated = false;
        await withCleanupPreservingError(
          'Downstream event deduplication fixture',
          async () => {
            await orm.em
              .getConnection()
              .execute(`CREATE TABLE "${table}" (event_id uuid NOT NULL)`);
            tableCreated = true;
            await persistEvents([event]);
            const repository = new MikroOrmOutboxRepository(
              orm.em.fork({ clear: true }),
            );
            const message = await repository.findByEventId(event.eventId);
            if (!message)
              throw new Error('Expected the persisted Outbox event');
            const publisher = new SqsIntegrationEventPublisher(
              queue.client,
              new ConfigService({ SQS_EVENTS_QUEUE_URL: queue.queueUrl }),
              PUBLISH_TIMEOUT_MS,
              createNativeTimeoutScheduler(),
            );
            await publisher.publish(message);

            const consume = async () => {
              const response = await queue.client.send(
                new ReceiveMessageCommand({
                  QueueUrl: queue.queueUrl,
                  MaxNumberOfMessages: 1,
                  WaitTimeSeconds: 5,
                }),
              );
              const message = response.Messages?.[0];
              if (
                !message?.Body ||
                !message.ReceiptHandle ||
                !message.MessageId
              ) {
                throw new Error('Expected a downstream SQS delivery');
              }
              const payload = snapshotJsonObject(
                JSON.parse(message.Body) as unknown,
              );
              if (payload.eventId !== event.eventId)
                throw new Error('Unexpected event');
              const hash = createHash('sha256')
                .update(message.Body)
                .digest('hex');
              const outcome = await orm.em.fork().transactional(async (em) => {
                const token = randomUUID();
                const inbox = new MikroOrmInboxRepository(em);
                const claim = await inbox.claimProcessing(
                  consumerName,
                  event.eventId,
                  hash,
                  payload,
                  token,
                  30000,
                );
                if (claim.kind === 'claimed') {
                  const tx = em.getTransactionContext();
                  if (!tx) throw new Error('Expected downstream transaction');
                  await em
                    .getConnection()
                    .execute(
                      `INSERT INTO "${table}" (event_id) VALUES (?)`,
                      [event.eventId],
                      'run',
                      tx,
                    );
                  if (
                    !(await inbox.markProcessed(
                      consumerName,
                      event.eventId,
                      token,
                    ))
                  ) {
                    throw new Error('Downstream inbox confirmation failed');
                  }
                } else if (claim.kind !== 'processed') {
                  throw new Error(
                    `Unexpected downstream inbox outcome: ${claim.kind}`,
                  );
                }
                return claim.kind;
              });
              await queue.client.send(
                new DeleteMessageCommand({
                  QueueUrl: queue.queueUrl,
                  ReceiptHandle: message.ReceiptHandle,
                }),
              );
              return {
                body: message.Body,
                messageId: message.MessageId,
                outcome,
              };
            };
            const first = await consume();
            // A distinct broker deduplication ID simulates a duplicate delivered after
            // the FIFO deduplication window while keeping the application event identical.
            await queue.client.send(
              new SendMessageCommand({
                QueueUrl: queue.queueUrl,
                MessageBody: first.body,
                MessageGroupId: event.aggregateId,
                MessageDeduplicationId: randomUUID(),
              }),
            );
            const second = await consume();
            expect(first.outcome).toBe('claimed');
            expect(second.outcome).toBe('processed');
            expect(second.body).toBe(first.body);
            expect(second.messageId).not.toBe(first.messageId);
            const effects = (await orm.em
              .getConnection()
              .execute(
                `SELECT count(*)::int AS count FROM "${table}" WHERE event_id = ?`,
                [event.eventId],
              )) as Array<{ count: number }>;
            expect(effects).toEqual([{ count: 1 }]);
          },
          async () => {
            await orm.em
              .getConnection()
              .execute(
                'DELETE FROM inbox_messages WHERE consumer_name = ? AND message_id = ?',
                [consumerName, event.eventId],
              );
            if (tableCreated)
              await orm.em.getConnection().execute(`DROP TABLE "${table}"`);
            await deleteOutboxEvents([event.eventId]);
          },
        );
      });
    });

    it('uses three independent worker processes to claim and publish concurrently', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const events = [
          createWalletBalanceEvent(),
          createWalletBalanceEvent(),
          createWalletBalanceEvent(),
        ];
        const eventIds = events.map((event) => event.eventId);
        const workers = Array.from(
          { length: 3 },
          () => new OutboxWorkerProcess(queue.queueUrl),
        );

        await withCleanupPreservingError(
          'Three-process Outbox concurrency integration test',
          async () => {
            await persistEvents(events);

            const ready = await Promise.all(
              workers.map((worker) => worker.waitForMessage('ready')),
            );
            const processIds = workers.map((worker) => {
              const processId = worker.processId;
              if (processId === undefined) {
                throw new Error('Outbox worker process has no PID');
              }
              return processId;
            });
            expect(ready.map((message) => message.processId)).toEqual(
              processIds,
            );
            expect(
              new Set(ready.map((message) => message.processId)).size,
            ).toBe(3);
            expect(
              new Set(ready.map((message) => message.postgresPid)).size,
            ).toBe(3);

            for (const worker of workers) {
              worker.sendCommand('run');
            }

            const claims = await Promise.all(
              workers.map((worker) => worker.waitForMessage('claimed')),
            );
            expect(claims.every((claim) => claim.eventIds.length === 1)).toBe(
              true,
            );

            const claimedEventIds = claims.flatMap((claim) => claim.eventIds);
            expect(new Set(claimedEventIds).size).toBe(3);
            expect([...claimedEventIds].sort()).toEqual([...eventIds].sort());

            const tokenByEventId = new Map<string, string>();
            for (const claim of claims) {
              claim.eventIds.forEach((eventId, index) => {
                const token = claim.leaseTokens[index];
                if (!token) {
                  throw new Error(
                    `Claim for ${eventId} omitted its lease token`,
                  );
                }
                tokenByEventId.set(eventId, token);
              });
            }
            expect(new Set(tokenByEventId.values()).size).toBe(3);

            const pidList = ready.map((message) => message.postgresPid);
            const activityRows = (await orm.em.getConnection().execute(
              `SELECT pid FROM pg_stat_activity
                 WHERE pid IN (${pidList.map(() => '?').join(', ')})`,
              pidList,
            )) as Array<{ pid: number }>;
            expect(
              new Set(activityRows.map((row) => Number(row.pid))).size,
            ).toBe(3);

            const claimedStates = await findOutboxStates(eventIds);
            expect(claimedStates).toHaveLength(3);
            for (const row of claimedStates) {
              const expectedToken = tokenByEventId.get(row.event_id);
              if (expectedToken === undefined) {
                throw new Error(
                  `No lease token found for claimed event ${row.event_id}`,
                );
              }
              expect(row.published_at).toBeNull();
              expect(row.lease_token).toBe(expectedToken);
              expect(row.lease_until).not.toBeNull();
            }

            for (const worker of workers) {
              worker.sendCommand('release');
            }

            const completions = await Promise.all(
              workers.map((worker) => worker.waitForMessage('completed')),
            );
            for (const completion of completions) {
              expect(completion.result).toMatchObject({
                claimed: 1,
                published: 1,
                confirmed: 1,
                publicationFailures: 0,
              });
            }

            const exits = await Promise.all(
              workers.map((worker) => worker.waitForExit()),
            );
            expect(exits.map((exit) => exit.code)).toEqual([0, 0, 0]);

            const receivedEventIds = new Set<string>();
            for (let index = 0; index < events.length; index += 1) {
              const received = JSON.parse(
                await queue.receiveMessage(10_000),
              ) as { eventId: string };
              receivedEventIds.add(received.eventId);
            }
            expect(receivedEventIds).toEqual(new Set(eventIds));

            const finalStates = await findOutboxStates(eventIds);
            expect(finalStates).toHaveLength(3);
            for (const row of finalStates) {
              expect(row.published_at).not.toBeNull();
              expect(row.lease_token).toBeNull();
              expect(row.lease_until).toBeNull();
            }
          },
          async () => {
            const cleanupErrors: unknown[] = [];
            for (const worker of workers) {
              try {
                await worker.terminate();
              } catch (error) {
                cleanupErrors.push(error);
              }
            }
            try {
              await deleteOutboxEvents(eventIds);
            } catch (error) {
              cleanupErrors.push(error);
            }
            throwCleanupErrors(
              cleanupErrors,
              'Failed to clean up three-process Outbox test',
            );
          },
        );
      });
    });

    it('recovers a committed claim after the worker process is killed', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const event = createWalletBalanceEvent();
        const workers = [
          new OutboxWorkerProcess(queue.queueUrl),
          new OutboxWorkerProcess(queue.queueUrl),
        ];

        await withCleanupPreservingError(
          'Outbox worker restart integration test',
          async () => {
            await persistEvents([event]);

            const firstWorker = workers[0];
            const firstReady = await firstWorker.waitForMessage('ready');
            firstWorker.sendCommand('run');
            const firstClaim = await firstWorker.waitForMessage('claimed');
            expect(firstClaim.eventIds).toEqual([event.eventId]);
            const firstLeaseToken = firstClaim.leaseTokens[0];
            if (firstLeaseToken === undefined) {
              throw new Error(
                `Claim for ${event.eventId} omitted its lease token`,
              );
            }

            const stateBeforeKill = await findOutboxState(event.eventId);
            expect(stateBeforeKill.published_at).toBeNull();
            expect(stateBeforeKill.lease_token).toBe(firstLeaseToken);
            expect(stateBeforeKill.lease_until).not.toBeNull();

            const killedExit = await firstWorker.terminate();
            expect(killedExit.code).not.toBe(0);

            const stateAfterKill = await findOutboxState(event.eventId);
            expect(stateAfterKill.published_at).toBeNull();
            expect(stateAfterKill.lease_token).toBe(firstLeaseToken);
            expect(stateAfterKill.lease_until).not.toBeNull();

            await orm.em.getConnection().execute(
              `UPDATE outbox_messages
               SET lease_until = clock_timestamp() - INTERVAL '1 second',
                   next_attempt_at = clock_timestamp() - INTERVAL '1 second'
               WHERE event_id = ? AND published_at IS NULL`,
              [event.eventId],
            );

            const secondWorker = workers[1];
            const secondReady = await secondWorker.waitForMessage('ready');
            expect(secondReady.postgresPid).not.toBe(firstReady.postgresPid);
            secondWorker.sendCommand('run');
            const secondClaim = await secondWorker.waitForMessage('claimed');
            expect(secondClaim.eventIds).toEqual([event.eventId]);
            secondWorker.sendCommand('release');

            const completion = await secondWorker.waitForMessage('completed');
            expect(completion.result).toMatchObject({
              claimed: 1,
              published: 1,
              confirmed: 1,
              publicationFailures: 0,
            });
            const exit = await secondWorker.waitForExit();
            expect(exit.code).toBe(0);

            const received = JSON.parse(await queue.receiveMessage(10_000)) as {
              eventId: string;
            };
            expect(received.eventId).toBe(event.eventId);

            const recoveredState = await findOutboxState(event.eventId);
            expect(recoveredState.published_at).not.toBeNull();
            expect(recoveredState.lease_token).toBeNull();
            expect(recoveredState.lease_until).toBeNull();
          },
          async () => {
            const cleanupErrors: unknown[] = [];
            for (const worker of workers) {
              try {
                await worker.terminate();
              } catch (error) {
                cleanupErrors.push(error);
              }
            }
            try {
              await deleteOutboxEvents([event.eventId]);
            } catch (error) {
              cleanupErrors.push(error);
            }
            throwCleanupErrors(
              cleanupErrors,
              'Failed to clean up Outbox worker restart test',
            );
          },
        );
      });
    });
  },
);

function createWorker(
  repository: OutboxRepository,
  client: SQSClient,
  queueUrl: string,
): OutboxPublisherWorker {
  return new OutboxPublisherWorker(
    repository,
    new SqsIntegrationEventPublisher(
      client,
      new ConfigService({ SQS_EVENTS_QUEUE_URL: queueUrl }),
      PUBLISH_TIMEOUT_MS,
      createNativeTimeoutScheduler(),
    ),
    createWorkerOptions(),
    { now: () => new Date() } satisfies OutboxWorkerClock,
  );
}

function createWorkerOptions(): OutboxWorkerOptions {
  const batchSize = 1;
  const requiredLeaseMs =
    batchSize * (PUBLISH_TIMEOUT_MS + LEASE_MARGIN_MS) + LEASE_MARGIN_MS;

  return {
    enabled: false,
    pollIntervalMs: 1_000,
    batchSize,
    publishTimeoutMs: PUBLISH_TIMEOUT_MS,
    leaseMarginPerMessageMs: LEASE_MARGIN_MS,
    leaseDurationMs: requiredLeaseMs + 1_000,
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

function createWalletBalanceEvent(): WalletBalanceChanged {
  const occurredAt = new Date();
  const { wallet, openingEntry } = Wallet.open({
    id: randomUUID(),
    playerId: randomUUID(),
    initialBalance: Money.from({
      amount: '25.00',
      currency: 'BRL',
    }),
    at: occurredAt,
    openingTransactionId: randomUUID(),
    openingEntryId: randomUUID(),
  });
  if (!openingEntry) {
    throw new Error('Expected a positive wallet opening ledger entry');
  }

  return WalletBalanceChanged.from(
    wallet,
    openingEntry,
    createEventContext({
      correlationId: randomUUID(),
      causationId: randomUUID(),
    }),
  );
}

async function persistEvents(events: WalletBalanceChanged[]): Promise<void> {
  const em = getIntegrationOrm().em.fork({ clear: true });
  await em.transactional(async (transactionalEm) => {
    const repository = new MikroOrmOutboxRepository(transactionalEm);
    for (const event of events) {
      await persistIntegrationEvent(repository, event, 'Wallet');
    }
    await transactionalEm.flush();
  });
}

async function findOutboxState(
  eventId: string,
  includeRetryClock = false,
): Promise<OutboxStateRow> {
  const result = await findOutboxStates([eventId], includeRetryClock);
  const row = result[0];
  if (!row) {
    throw new Error(`Outbox message ${eventId} was not found`);
  }

  return row;
}

async function findOutboxStates(
  eventIds: string[],
  includeRetryClock = false,
): Promise<OutboxStateRow[]> {
  const retryClockColumn = includeRetryClock
    ? ', next_attempt_at > clock_timestamp() AS retry_in_future'
    : '';
  return (await getIntegrationOrm()
    .em.getConnection()
    .execute(
      `SELECT event_id, published_at, lease_token, lease_until, attempts,
            next_attempt_at, last_error${retryClockColumn}
     FROM outbox_messages
     WHERE event_id IN (${eventIds.map(() => '?').join(', ')})`,
      eventIds,
    )) as OutboxStateRow[];
}

async function deleteOutboxEvents(eventIds: string[]): Promise<void> {
  if (eventIds.length === 0) {
    return;
  }

  await getIntegrationOrm()
    .em.getConnection()
    .execute(
      `DELETE FROM outbox_messages
     WHERE event_id IN (${eventIds.map(() => '?').join(', ')})`,
      eventIds,
    );
}

function getIntegrationOrm(): MikroORM {
  if (!integrationOrm) {
    throw new Error('Integration ORM is not initialized');
  }

  return integrationOrm;
}

async function cleanupOutboxTestResources(
  eventIds: string[],
  workers: OutboxPublisherWorker[],
): Promise<void> {
  const errors: unknown[] = [];
  for (const worker of workers) {
    try {
      await worker.stopAndWait();
    } catch (error) {
      errors.push(error);
    }
  }
  try {
    await deleteOutboxEvents(eventIds);
  } catch (error) {
    errors.push(error);
  }
  throwCleanupErrors(errors, 'Failed to clean up Outbox integration test');
}

function throwCleanupErrors(errors: unknown[], message: string): void {
  if (errors.length === 1) {
    throw errors[0];
  }
  if (errors.length > 1) {
    throw new AggregateError(errors, message);
  }
}

function failMarkPublished(repository: OutboxRepository): OutboxRepository {
  return {
    findByEventId: (eventId) => repository.findByEventId(eventId),
    findDueUnpublished: (at, limit) => repository.findDueUnpublished(at, limit),
    claimDue: (limit, leaseDurationMs) =>
      repository.claimDue(limit, leaseDurationMs),
    async markPublished() {
      throw new Error('Injected failure before Outbox confirmation');
    },
    scheduleRetry: (id, leaseToken, at, error, maxBackoffMs) =>
      repository.scheduleRetry(id, leaseToken, at, error, maxBackoffMs),
    save: (message) => repository.save(message),
  };
}

function queueUrlForMissingSibling(
  existingQueueUrl: string,
  missingQueueName: string,
): string {
  const url = new URL(existingQueueUrl);
  const finalSlash = url.pathname.lastIndexOf('/');
  url.pathname = `${url.pathname.slice(0, finalSlash + 1)}${missingQueueName}`;
  return url.toString();
}
