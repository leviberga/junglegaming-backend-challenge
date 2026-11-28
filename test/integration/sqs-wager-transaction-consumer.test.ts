/* oxlint-disable typescript/unbound-method -- Saved methods are invoked with their original receiver using call. */
import { afterAll, beforeAll, describe, expect, it, spyOn } from 'bun:test';
import { ConfigService } from '@nestjs/config';
import { randomUUID } from 'node:crypto';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import {
  ChangeMessageVisibilityCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  SetQueueAttributesCommand,
} from '@aws-sdk/client-sqs';

import { SqsWagerTransactionConsumer } from '../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';
import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { InboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { MikroOrmWalletRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmWagerTransactionRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import { MikroOrmPendingReferenceJobRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-pending-reference-job.repository';
import { MikroOrmOutboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { MikroOrmInboxRepository } from '../../src/infrastructure/persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { PendingReferenceRecoveryWorker } from '../../src/infrastructure/persistence/mikro-orm/pending-reference-recovery.worker';
import { createPendingReferenceWorkerOptions } from '../../src/application/workers/pending-reference/pending-reference-worker.options';
import {
  readOptionalSqsIntegrationConfig,
  withTemporaryFifoQueue,
} from './helpers/localstack-sqs';
import { withCleanupPreservingError } from './helpers/with-cleanup-preserving-error';
import { deleteTestLedgerEntries } from './helpers/ledger-cleanup';
import { MetricsService } from '../../src/observability/metrics.service';
import { AcceptanceChildProcess } from './helpers/acceptance-child-process';

const integrationConfig = readOptionalSqsIntegrationConfig();
const databaseConfig = integrationConfig?.database;

describe.skipIf(!integrationConfig)(
  'SQS wager transaction consumer PostgreSQL + LocalStack integration',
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
        entities: [
          WalletEntity,
          WalletLedgerEntryEntity,
          WagerTransactionEntity,
          InboxMessageEntity,
          OutboxMessageEntity,
        ],
        metadataProvider: ReflectMetadataProvider,
      });
    });

    afterAll(async () => {
      await orm?.close();
    });

    it('commits all acceptance records in the same PostgreSQL transaction before DeleteMessage', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, walletId, client }) => {
          const transactionIds: string[] = [];
          const record = async (
            em: import('@mikro-orm/postgresql').EntityManager,
          ) => {
            const tx = em.getTransactionContext();
            if (!tx) throw new Error('transaction missing');
            const rows = (await em
              .getConnection()
              .execute(
                'SELECT txid_current()::text AS id',
                [],
                'all',
                tx,
              )) as Array<{ id: string }>;
            transactionIds.push(rows[0]!.id);
          };
          const originalContext =
            MikroOrmWagerTransactionRepository.prototype
              .savePendingReferenceContext;
          const originalWager =
            MikroOrmWagerTransactionRepository.prototype.save;
          const wagerSpy = spyOn(
            MikroOrmWagerTransactionRepository.prototype,
            'save',
          ).mockImplementation(async function (
            this: MikroOrmWagerTransactionRepository,
            wager,
          ) {
            await record(this['em']);
            return originalWager.call(this, wager);
          });
          const contextSpy = spyOn(
            MikroOrmWagerTransactionRepository.prototype,
            'savePendingReferenceContext',
          ).mockImplementation(async function (
            this: MikroOrmWagerTransactionRepository,
            id,
            context,
          ) {
            await record(this['em']);
            return originalContext.call(this, id, context);
          });
          const originalJob =
            MikroOrmPendingReferenceJobRepository.prototype.create;
          const jobSpy = spyOn(
            MikroOrmPendingReferenceJobRepository.prototype,
            'create',
          ).mockImplementation(async function (
            this: MikroOrmPendingReferenceJobRepository,
            id,
          ) {
            await record(this['em']);
            return originalJob.call(this, id);
          });
          const originalEvent = MikroOrmOutboxRepository.prototype.save;
          const eventSpy = spyOn(
            MikroOrmOutboxRepository.prototype,
            'save',
          ).mockImplementation(async function (
            this: MikroOrmOutboxRepository,
            event,
          ) {
            await record(this['em']);
            return originalEvent.call(this, event);
          });
          const originalInbox = MikroOrmInboxRepository.prototype.markProcessed;
          const inboxSpy = spyOn(
            MikroOrmInboxRepository.prototype,
            'markProcessed',
          ).mockImplementation(async function (
            this: MikroOrmInboxRepository,
            consumerName,
            id,
            token,
          ) {
            await record(this['em']);
            return originalInbox.call(this, consumerName, id, token);
          });
          let checked = false;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand') {
                const rows = (await orm.em
                  .fork()
                  .getConnection()
                  .execute(
                    `SELECT i.status, t.status AS wager_status, c.correlation_id, j.status AS job_status,
                 (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text AND o.event_type = 'WagerTransactionPendingReference') AS events
               FROM inbox_messages i JOIN wager_transactions t ON t.wallet_id = ?
               JOIN wager_pending_reference_contexts c ON c.transaction_id = t.id
               JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id
               WHERE i.consumer_name = ? AND i.message_id = ?`,
                    [
                      walletId,
                      SqsWagerTransactionConsumer.name,
                      body.messageId,
                    ],
                  )) as Array<{
                  status: string;
                  wager_status: string;
                  correlation_id: string;
                  job_status: string;
                  events: number;
                }>;
                expect(rows).toEqual([
                  {
                    status: 'processed',
                    wager_status: 'PENDING_REFERENCE',
                    correlation_id: body.messageId,
                    job_status: 'READY',
                    events: 1,
                  },
                ]);
                expect(transactionIds).toHaveLength(5);
                expect(new Set(transactionIds).size).toBe(1);
                checked = true;
              }
              return next(args);
            },
            { step: 'initialize', name: 'verifyPendingCommit' },
          );
          try {
            await send(body);
            expect(await consumer.runOnce()).toBe(1);
            expect(checked).toBe(true);
          } finally {
            contextSpy.mockRestore();
            wagerSpy.mockRestore();
            jobSpy.mockRestore();
            eventSpy.mockRestore();
            inboxSpy.mockRestore();
          }
        },
      );
    });

    it('recovers a committed message after DeleteMessage fails', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, client, metrics }) => {
          let fail = true;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand' && fail) {
                fail = false;
                throw new Error('injected delete failure');
              }
              return next(args);
            },
            { step: 'initialize', name: 'failFirstDelete' },
          );
          await send(body);
          expect(await consumer.runOnce()).toBe(1);
          expect(await consumer.runOnce()).toBe(1);
          expect(
            metrics.snapshot().transactionsByStatus.PENDING_REFERENCE,
          ).toBe(1);
          expect(metrics.snapshot().duplicates).toBe(1);
          const rows = (await orm.em.getConnection().execute(
            `SELECT i.status,
             (SELECT count(*)::int FROM wager_pending_reference_jobs j JOIN wager_transactions t ON t.id = j.transaction_id WHERE t.wallet_id = ?) AS jobs,
             (SELECT count(*)::int FROM outbox_messages o JOIN wager_transactions t ON o.aggregate_id = t.id::text WHERE t.wallet_id = ?) AS events
           FROM inbox_messages i WHERE i.consumer_name = ? AND i.message_id = ?`,
            [
              body.data.walletId,
              body.data.walletId,
              SqsWagerTransactionConsumer.name,
              body.messageId,
            ],
          )) as Array<{ status: string; jobs: number; events: number }>;
          expect(rows).toEqual([{ status: 'processed', jobs: 1, events: 1 }]);
        },
      );
    }, 30_000);

    it('recovers a BET after the consumer process dies after commit and before SQS ACK', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, walletId, client, queueUrl }) => {
          const bet = {
            ...body,
            data: {
              ...body.data,
              kind: 'BET',
              referenceExternalTransactionId: undefined,
            },
          };
          await send(bet);
          const child = new AcceptanceChildProcess(
            'sqs-consumer-crash-child.ts',
            [queueUrl],
          );
          try {
            const committed = await child.waitFor('CONSUMER_COMMITTED');
            if (
              typeof committed !== 'object' ||
              committed === null ||
              !('receipt' in committed) ||
              typeof committed.receipt !== 'string'
            ) {
              throw new Error('Invalid consumer process response');
            }
            const readEffects = async () =>
              (await orm.em
                .fork()
                .getConnection()
                .execute(
                  `SELECT w.balance::text, i.status AS inbox_status,
                 (SELECT count(*)::int FROM wager_transactions t WHERE t.wallet_id = w.id AND t.status = 'PROCESSED') AS transactions,
                 (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.wallet_id = w.id AND l.direction = 'DEBIT') AS debits,
                 (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.wallet_id = w.id) AS ledger_entries,
                 (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = w.id::text OR
                    o.aggregate_id IN (SELECT t.id::text FROM wager_transactions t WHERE t.wallet_id = w.id)) AS events
               FROM wallets w JOIN inbox_messages i ON i.message_id = ? AND i.consumer_name = ?
               WHERE w.id = ?`,
                  [bet.messageId, SqsWagerTransactionConsumer.name, walletId],
                )) as Array<{
                balance: string;
                inbox_status: string;
                transactions: number;
                debits: number;
                ledger_entries: number;
                events: number;
              }>;
            const expected = [
              {
                balance: '75.00',
                inbox_status: 'processed',
                transactions: 1,
                debits: 1,
                ledger_entries: 1,
                events: 2,
              },
            ];
            expect(await readEffects()).toEqual(expected);
            await child.kill();
            await client.send(
              new ChangeMessageVisibilityCommand({
                QueueUrl: queueUrl,
                ReceiptHandle: committed.receipt,
                VisibilityTimeout: 0,
              }),
            );
            expect(await consumer.runOnce()).toBe(1);
            expect(await readEffects()).toEqual(expected);
            const remaining = await client.send(
              new ReceiveMessageCommand({
                QueueUrl: queueUrl,
                MaxNumberOfMessages: 1,
                WaitTimeSeconds: 1,
              }),
            );
            expect(remaining.Messages ?? []).toHaveLength(0);
          } finally {
            await child.kill();
          }
        },
      );
    }, 45_000);

    it('commits the replay alias and Inbox together before acknowledging', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, ids, client }) => {
          await send(body);
          expect(await consumer.runOnce()).toBe(1);
          const replay = {
            ...body,
            messageId: `alias-replay-${randomUUID()}`,
            data: { ...body.data, idempotencyKey: `alias-${randomUUID()}` },
          };
          ids.push(replay.messageId);
          const txids: string[] = [];
          const record = async (
            em: import('@mikro-orm/postgresql').EntityManager,
          ) => {
            const tx = em.getTransactionContext();
            if (!tx) throw new Error('transaction missing');
            const rows = (await em
              .getConnection()
              .execute(
                'SELECT txid_current()::text AS id',
                [],
                'all',
                tx,
              )) as Array<{ id: string }>;
            txids.push(rows[0].id);
          };
          const originalReserve =
            MikroOrmWagerTransactionRepository.prototype.reserveIdempotencyKey;
          const reserveSpy = spyOn(
            MikroOrmWagerTransactionRepository.prototype,
            'reserveIdempotencyKey',
          ).mockImplementation(async function (
            this: MikroOrmWagerTransactionRepository,
            provider,
            key,
            id,
          ) {
            await record(this['em']);
            return originalReserve.call(this, provider, key, id);
          });
          const originalMark = MikroOrmInboxRepository.prototype.markProcessed;
          const markSpy = spyOn(
            MikroOrmInboxRepository.prototype,
            'markProcessed',
          ).mockImplementation(async function (
            this: MikroOrmInboxRepository,
            consumerName,
            id,
            token,
          ) {
            await record(this['em']);
            return originalMark.call(this, consumerName, id, token);
          });
          let verified = false;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand') {
                const rows = await orm.em
                  .fork()
                  .getConnection()
                  .execute(
                    `SELECT i.status, k.transaction_id,
                   (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
                   (SELECT count(*)::int FROM wager_pending_reference_contexts c WHERE c.transaction_id = t.id) AS contexts,
                   (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text) AS events
                 FROM inbox_messages i
                 JOIN wager_idempotency_keys k ON k.provider_id = ? AND k.idempotency_key = ?
                 JOIN wager_transactions t ON t.id = k.transaction_id
                 WHERE i.consumer_name = ? AND i.message_id = ?`,
                    [
                      replay.data.providerId,
                      replay.data.idempotencyKey,
                      SqsWagerTransactionConsumer.name,
                      replay.messageId,
                    ],
                  );
                expect(rows).toEqual([
                  {
                    status: 'processed',
                    transaction_id: expect.any(String),
                    jobs: 1,
                    contexts: 1,
                    events: 1,
                  },
                ]);
                expect(txids).toHaveLength(2);
                expect(new Set(txids).size).toBe(1);
                verified = true;
              }
              return next(args);
            },
            { step: 'initialize', name: 'verifyAliasCommit' },
          );
          try {
            await send(replay);
            expect(await consumer.runOnce()).toBe(1);
            expect(verified).toBe(true);
          } finally {
            reserveSpy.mockRestore();
            markSpy.mockRestore();
          }
        },
      );
    });

    it('rolls back a replay alias and does not ACK when Inbox confirmation fails', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, ids, client }) => {
          await send(body);
          expect(await consumer.runOnce()).toBe(1);
          const replay = {
            ...body,
            messageId: `alias-failure-${randomUUID()}`,
            data: { ...body.data, idempotencyKey: `alias-${randomUUID()}` },
          };
          ids.push(replay.messageId);
          let deleted = 0;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand') deleted++;
              return next(args);
            },
            { step: 'initialize', name: 'countAliasDeletes' },
          );
          const markSpy = spyOn(
            MikroOrmInboxRepository.prototype,
            'markProcessed',
          ).mockRejectedValueOnce(
            new Error('injected Inbox confirmation failure'),
          );
          const originalReserve =
            MikroOrmWagerTransactionRepository.prototype.reserveIdempotencyKey;
          let reserved = false;
          const reserveSpy = spyOn(
            MikroOrmWagerTransactionRepository.prototype,
            'reserveIdempotencyKey',
          ).mockImplementation(async function (
            this: MikroOrmWagerTransactionRepository,
            provider,
            key,
            transactionId,
          ) {
            const result = await originalReserve.call(
              this,
              provider,
              key,
              transactionId,
            );
            reserved = result;
            return result;
          });
          try {
            await send(replay);
            expect(await consumer.runOnce()).toBe(1);
            expect(reserved).toBe(true);
            expect(deleted).toBe(0);
            const rows = await orm.em
              .fork()
              .getConnection()
              .execute(
                'SELECT transaction_id FROM wager_idempotency_keys WHERE provider_id = ? AND idempotency_key = ?',
                [replay.data.providerId, replay.data.idempotencyKey],
              );
            expect(rows).toEqual([]);
            const inbox = await orm.em
              .fork()
              .getConnection()
              .execute(
                'SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?',
                [SqsWagerTransactionConsumer.name, replay.messageId],
              );
            expect(inbox).toEqual([{ status: 'pending' }]);
          } finally {
            markSpy.mockRestore();
            reserveSpy.mockRestore();
          }
        },
      );
    });

    it('confirms uncertain commit outcomes in a new transaction before deciding ACK', async () => {
      for (const scenario of ['committed', 'rolled-back', 'unavailable']) {
        const committed = scenario !== 'rolled-back';
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, client }) => {
            let deleted = 0;
            client.middlewareStack.add(
              (next, context) => async (args) => {
                if (context.commandName === 'DeleteMessageCommand') deleted++;
                return next(args);
              },
              { step: 'initialize', name: 'observeCommitDelete' },
            );
            const forkSpy = spyOn(orm.em, 'fork').mockImplementationOnce(
              function (options) {
                forkSpy.mockRestore();
                const fork = orm.em.fork(options);
                const transactional = fork.transactional.bind(fork);
                spyOn(fork, 'transactional').mockImplementationOnce(
                  async (callback, options) => {
                    if (committed) {
                      await transactional(callback, options);
                      throw new Error('injected lost commit response');
                    }
                    return transactional(async (em) => {
                      await callback(em);
                      throw new Error('injected rollback at commit boundary');
                    }, options);
                  },
                );
                return fork;
              },
            );
            const confirmationFailure =
              scenario === 'unavailable'
                ? spyOn(
                    MikroOrmInboxRepository.prototype,
                    'findByConsumerAndMessageId',
                  ).mockRejectedValueOnce(
                    new Error('confirmation database unavailable'),
                  )
                : undefined;
            try {
              await send(body);
              expect(await consumer.runOnce()).toBe(1);
              const rows = (await orm.em
                .getConnection()
                .execute(
                  'SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?',
                  [SqsWagerTransactionConsumer.name, body.messageId],
                )) as Array<{ status: string }>;
              expect(rows).toEqual(committed ? [{ status: 'processed' }] : []);
              expect(deleted).toBe(scenario === 'committed' ? 1 : 0);
            } finally {
              forkSpy.mockRestore();
              confirmationFailure?.mockRestore();
            }
          },
        );
      }
    }, 30_000);

    for (const kind of ['REFUND', 'WIN'] as const) {
      it(`revalidates a ${kind} replay after the worker finishes the pending wager`, async () => {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, ids }) => {
            const wager = { ...body, data: { ...body.data, kind } };
            await send(wager);
            expect(await consumer.runOnce()).toBe(1);
            const bet = {
              ...wagerEnvelope(
                `bet-${randomUUID()}`,
                walletId,
                body.data.playerId,
              ),
              data: {
                ...body.data,
                kind: 'BET',
                externalTransactionId: body.data.referenceExternalTransactionId,
                idempotencyKey: `bet-${randomUUID()}`,
                referenceExternalTransactionId: undefined,
              },
            };
            ids.push(bet.messageId);
            await send(bet);
            expect(await consumer.runOnce()).toBe(1);
            const replayId = `replay-${randomUUID()}`;
            const replayKey = `replay-key-${randomUUID()}`;
            ids.push(replayId);
            let release!: () => void;
            let entered!: () => void;
            const gate = new Promise<void>((resolve) => {
              release = resolve;
            });
            const waiting = new Promise<void>((resolve) => {
              entered = resolve;
            });
            let replayPid = 0;
            let workerPid = 0;
            const original =
              MikroOrmWagerTransactionRepository.prototype
                .findByProviderIdAndExternalTransactionId;
            const pause = spyOn(
              MikroOrmWagerTransactionRepository.prototype,
              'findByProviderIdAndExternalTransactionId',
            ).mockImplementationOnce(async function (
              this: MikroOrmWagerTransactionRepository,
              providerId,
              externalId,
            ) {
              const result = await original.call(this, providerId, externalId);
              const rows = (await this['em']
                .getConnection()
                .execute(
                  'SELECT pg_backend_pid() AS pid',
                  [],
                  'all',
                  this['em'].getTransactionContext(),
                )) as Array<{ pid: number }>;
              replayPid = rows[0].pid;
              entered();
              await gate;
              return result;
            });
            const originalLock =
              MikroOrmPendingReferenceJobRepository.prototype.lockClaim;
            const workerLock = spyOn(
              MikroOrmPendingReferenceJobRepository.prototype,
              'lockClaim',
            ).mockImplementationOnce(async function (
              this: MikroOrmPendingReferenceJobRepository,
              claim,
            ) {
              const rows = (await this['em']
                .getConnection()
                .execute(
                  'SELECT pg_backend_pid() AS pid',
                  [],
                  'all',
                  this['em'].getTransactionContext(),
                )) as Array<{ pid: number }>;
              workerPid = rows[0].pid;
              return originalLock.call(this, claim);
            });
            try {
              await send({
                ...wager,
                messageId: replayId,
                data: { ...wager.data, idempotencyKey: replayKey },
              });
              const replay = consumer.runOnce();
              await Promise.race([
                waiting,
                new Promise<never>((_, reject) =>
                  setTimeout(
                    () => reject(new Error('replay barrier timed out')),
                    5000,
                  ),
                ),
              ]);
              await new PendingReferenceRecoveryWorker(
                orm.em,
                createPendingReferenceWorkerOptions(new ConfigService({})),
              ).runBatch();
              expect(workerPid).toBeGreaterThan(0);
              expect(replayPid).not.toBe(workerPid);
              release();
              expect(await replay).toBe(1);
              const rows = (await orm.em.getConnection().execute(
                `SELECT i.status, t.status AS wager_status,
              (SELECT count(*)::int FROM wager_pending_reference_jobs WHERE transaction_id = t.id) AS jobs,
              (SELECT count(*)::int FROM wallet_ledger_entries WHERE transaction_id = t.id) AS ledger,
              (SELECT count(*)::int FROM outbox_messages WHERE aggregate_id = t.id::text AND event_type = 'WagerTransactionProcessed') AS completed,
              (SELECT count(*)::int FROM wager_idempotency_keys WHERE transaction_id = t.id AND idempotency_key = ?) AS alias
             FROM inbox_messages i JOIN wager_transactions t ON t.wallet_id = ? AND t.kind = ?
             WHERE i.consumer_name = ? AND i.message_id = ?`,
                [
                  replayKey,
                  walletId,
                  kind,
                  SqsWagerTransactionConsumer.name,
                  replayId,
                ],
              )) as Array<{
                status: string;
                wager_status: string;
                jobs: number;
                ledger: number;
                completed: number;
                alias: number;
              }>;
              expect(rows).toEqual([
                {
                  status: 'processed',
                  wager_status: 'PROCESSED',
                  jobs: 0,
                  ledger: 1,
                  completed: 1,
                  alias: 1,
                },
              ]);
            } finally {
              release();
              pause.mockRestore();
              workerLock.mockRestore();
            }
          },
        );
      }, 30_000);
    }

    it('serializes competing consumers using independent PostgreSQL connections', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, ids, client }) => {
          const replayId = `concurrent-${randomUUID()}`;
          ids.push(replayId);
          const other = new SqsWagerTransactionConsumer(
            client,
            orm.em,
            new ConfigService({
              SQS_CONSUMER_ENABLED: 'true',
              SQS_TRANSACTIONS_QUEUE_URL: consumer['configService'].get(
                'SQS_TRANSACTIONS_QUEUE_URL',
              ),
              SQS_CONSUMER_MAX_BATCH_SIZE: '1',
              SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
              SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
            }),
          );
          let release!: () => void;
          let bothWaiting!: () => void;
          const gate = new Promise<void>((resolve) => {
            release = resolve;
          });
          const ready = new Promise<void>((resolve) => {
            bothWaiting = resolve;
          });
          const pids: number[] = [];
          const original = MikroOrmWalletRepository.prototype.findByIdForUpdate;
          const lookup = spyOn(
            MikroOrmWalletRepository.prototype,
            'findByIdForUpdate',
          ).mockImplementation(async function (
            this: MikroOrmWalletRepository,
            id,
          ) {
            const em = this['em'];
            const rows = (await em
              .getConnection()
              .execute(
                'SELECT pg_backend_pid() AS pid',
                [],
                'all',
                em.getTransactionContext(),
              )) as Array<{ pid: number }>;
            pids.push(rows[0]!.pid);
            if (pids.length === 2) bothWaiting();
            await gate;
            return original.call(this, id);
          });
          try {
            await send(body, 'group-a');
            await send({ ...body, messageId: replayId }, 'group-b');
            const first = consumer.runOnce();
            const second = other.runOnce();
            await Promise.race([
              ready,
              new Promise<never>((_, reject) =>
                setTimeout(
                  () => reject(new Error('concurrency barrier timed out')),
                  5000,
                ),
              ),
            ]);
            expect(new Set(pids).size).toBe(2);
            release();
            expect(await Promise.all([first, second])).toEqual([1, 1]);
            const rows = (await orm.em
              .getConnection()
              .execute(
                `SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id IN (?, ?) ORDER BY message_id`,
                [SqsWagerTransactionConsumer.name, body.messageId, replayId],
              )) as Array<{ status: string }>;
            expect(rows).toEqual([
              { status: 'processed' },
              { status: 'processed' },
            ]);
            const counts = (await orm.em.getConnection().execute(
              `SELECT (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS wagers,
                      (SELECT count(*)::int FROM wager_pending_reference_jobs j JOIN wager_transactions t ON t.id = j.transaction_id WHERE t.wallet_id = ?) AS jobs,
                      (SELECT count(*)::int FROM outbox_messages o JOIN wager_transactions t ON t.id::text = o.aggregate_id WHERE t.wallet_id = ?) AS events`,
              [body.data.walletId, body.data.walletId, body.data.walletId],
            )) as Array<{ wagers: number; jobs: number; events: number }>;
            expect(counts).toEqual([{ wagers: 1, jobs: 1, events: 1 }]);
          } finally {
            release();
            lookup.mockRestore();
          }
        },
      );
    }, 30_000);

    it('replays published pending events and rejects missing or inconsistent durable records', async () => {
      for (const scenario of [
        'published',
        'causation',
        'blocked',
        'missing-context',
        'missing-job',
        'wrong-event',
        'wrong-payload',
        'missing-event',
        'duplicate-event',
      ]) {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, ids }) => {
            await send(body);
            expect(await consumer.runOnce()).toBe(1);
            const connection = orm.em.getConnection();
            const rows = (await connection.execute(
              'SELECT id FROM wager_transactions WHERE wallet_id = ?',
              [walletId],
            )) as Array<{ id: string }>;
            const id = rows[0]!.id;
            if (scenario === 'published') {
              await connection.execute(
                'UPDATE outbox_messages SET published_at = clock_timestamp() WHERE aggregate_id = ?',
                [id],
              );
            } else if (scenario === 'causation') {
              await connection.execute(
                "UPDATE wager_pending_reference_contexts SET causation_id = 'original-cause' WHERE transaction_id = ?",
                [id],
              );
              await connection.execute(
                "UPDATE outbox_messages SET causation_id = 'original-cause', payload = jsonb_set(payload, '{causationId}', '\"original-cause\"'::jsonb) WHERE aggregate_id = ?",
                [id],
              );
            } else if (
              scenario === 'blocked' ||
              scenario === 'missing-context'
            ) {
              await connection.execute(
                `UPDATE wager_pending_reference_jobs SET status = 'BLOCKED', blocked_reason = 'test', blocked_at = clock_timestamp() WHERE transaction_id = ?`,
                [id],
              );
              if (scenario === 'missing-context')
                await connection.execute(
                  'DELETE FROM wager_pending_reference_contexts WHERE transaction_id = ?',
                  [id],
                );
            } else if (scenario === 'missing-job') {
              await connection.execute(
                'DELETE FROM wager_pending_reference_jobs WHERE transaction_id = ?',
                [id],
              );
            } else if (scenario === 'wrong-event') {
              await connection.execute(
                "UPDATE outbox_messages SET correlation_id = 'incorrect' WHERE aggregate_id = ?",
                [id],
              );
            } else if (scenario === 'wrong-payload') {
              await connection.execute(
                "UPDATE outbox_messages SET payload = jsonb_set(payload, '{correlationId}', '\"incorrect\"'::jsonb) WHERE aggregate_id = ?",
                [id],
              );
            } else if (scenario === 'missing-event') {
              await connection.execute(
                'DELETE FROM outbox_messages WHERE aggregate_id = ?',
                [id],
              );
            } else {
              await connection.execute(
                `INSERT INTO outbox_messages (id,event_id,event_type,event_version,aggregate_type,aggregate_id,payload,correlation_id,causation_id,occurred_at,created_at,attempts,next_attempt_at)
               SELECT gen_random_uuid(), gen_random_uuid()::text,event_type,event_version,aggregate_type,aggregate_id,payload,correlation_id,causation_id,occurred_at,created_at,0,next_attempt_at FROM outbox_messages WHERE aggregate_id = ?`,
                [id],
              );
            }
            const replayId = `replay-${randomUUID()}`;
            ids.push(replayId);
            await send({ ...body, messageId: replayId });
            expect(await consumer.runOnce()).toBe(1);
            const result = (await connection.execute(
              `SELECT status, last_error FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
              [SqsWagerTransactionConsumer.name, replayId],
            )) as Array<{ status: string; last_error: string | null }>;
            expect(result[0]?.status).toBe(
              scenario === 'published' ||
                scenario === 'causation' ||
                scenario === 'blocked'
                ? 'processed'
                : 'pending',
            );
            if (result[0]?.status === 'pending')
              expect(result[0]?.last_error).toContain('Pending replay');
            const counts = (await connection.execute(
              `SELECT (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS wagers,
                    (SELECT count(*)::int FROM wager_pending_reference_jobs WHERE transaction_id = ?) AS jobs,
                    (SELECT count(*)::int FROM wager_pending_reference_contexts WHERE transaction_id = ?) AS contexts,
                    (SELECT count(*)::int FROM outbox_messages WHERE aggregate_id = ?) AS events`,
              [walletId, id, id, id],
            )) as Array<{
              wagers: number;
              jobs: number;
              contexts: number;
              events: number;
            }>;
            expect(counts[0]).toEqual({
              wagers: 1,
              jobs: scenario === 'missing-job' ? 0 : 1,
              contexts: scenario === 'missing-context' ? 0 : 1,
              events:
                scenario === 'duplicate-event'
                  ? 2
                  : scenario === 'missing-event'
                    ? 0
                    : 1,
            });
          },
        );
      }
    }, 30_000);

    it('rolls back acceptance if context, job, event or Inbox persistence fails', async () => {
      for (const step of ['wager', 'context', 'job', 'outbox', 'inbox']) {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, client }) => {
            let deleted = false;
            client.middlewareStack.add(
              (next, context) => async (args) => {
                if (context.commandName === 'DeleteMessageCommand')
                  deleted = true;
                return next(args);
              },
              { step: 'initialize', name: 'observeRollbackDelete' },
            );
            let failure: { mockRestore(): void };
            if (step === 'wager') {
              const original =
                MikroOrmWagerTransactionRepository.prototype.save;
              failure = spyOn(
                MikroOrmWagerTransactionRepository.prototype,
                'save',
              ).mockImplementationOnce(async function (
                this: MikroOrmWagerTransactionRepository,
                wager,
              ) {
                await original.call(this, wager);
                throw new Error('injected wager');
              });
            } else if (step === 'context') {
              const original =
                MikroOrmWagerTransactionRepository.prototype
                  .savePendingReferenceContext;
              failure = spyOn(
                MikroOrmWagerTransactionRepository.prototype,
                'savePendingReferenceContext',
              ).mockImplementationOnce(async function (
                this: MikroOrmWagerTransactionRepository,
                id,
                context,
              ) {
                await original.call(this, id, context);
                throw new Error('injected context');
              });
            } else if (step === 'job') {
              const original =
                MikroOrmPendingReferenceJobRepository.prototype.create;
              failure = spyOn(
                MikroOrmPendingReferenceJobRepository.prototype,
                'create',
              ).mockImplementationOnce(async function (
                this: MikroOrmPendingReferenceJobRepository,
                id,
              ) {
                await original.call(this, id);
                throw new Error('injected job');
              });
            } else if (step === 'outbox') {
              const original = MikroOrmOutboxRepository.prototype.save;
              failure = spyOn(
                MikroOrmOutboxRepository.prototype,
                'save',
              ).mockImplementationOnce(async function (
                this: MikroOrmOutboxRepository,
                event,
              ) {
                await original.call(this, event);
                throw new Error('injected outbox');
              });
            } else {
              const original = MikroOrmInboxRepository.prototype.markProcessed;
              failure = spyOn(
                MikroOrmInboxRepository.prototype,
                'markProcessed',
              ).mockImplementationOnce(async function (
                this: MikroOrmInboxRepository,
                consumerName,
                id,
                token,
              ) {
                await original.call(this, consumerName, id, token);
                throw new Error('injected inbox');
              });
            }
            try {
              await send(body);
              expect(await consumer.runOnce()).toBe(1);
              const rows = (await orm.em.getConnection().execute(
                `SELECT (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS wagers,
                      (SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id = ?) AS ledger,
                      (SELECT count(*)::int FROM outbox_messages WHERE payload->'data'->>'walletId' = ?) AS events,
                      (SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?) AS inbox`,
                [
                  walletId,
                  walletId,
                  walletId,
                  SqsWagerTransactionConsumer.name,
                  body.messageId,
                ],
              )) as Array<{
                wagers: number;
                ledger: number;
                events: number;
                inbox: string;
              }>;
              expect(rows[0]).toEqual({
                wagers: 0,
                ledger: 0,
                events: 0,
                inbox: 'pending',
              });
              expect(deleted).toBe(false);
            } finally {
              failure.mockRestore();
            }
          },
        );
      }
    }, 30_000);

    it('redrives repeated technical failures without accepting the pending wager', async () => {
      await withTemporaryFifoQueue(async (dlq) => {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, client }) => {
            await configureRedrive(
              {
                client,
                queueUrl: consumer['configService'].get(
                  'SQS_TRANSACTIONS_QUEUE_URL',
                )!,
              },
              dlq.queueUrl,
            );
            const failure = spyOn(
              MikroOrmWagerTransactionRepository.prototype,
              'savePendingReferenceContext',
            ).mockRejectedValue(new Error('persistent technical failure'));
            try {
              await send(body);
              expect(await consumer.runOnce()).toBe(1);
              expect(await consumer.runOnce()).toBe(1);
              await triggerRedrive(
                client,
                consumer['configService'].get('SQS_TRANSACTIONS_QUEUE_URL')!,
              );
              expect(await dlq.receiveMessage(5000)).toBe(JSON.stringify(body));
              const rows = (await orm.em.getConnection().execute(
                `SELECT (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS wagers,
                      status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
                [walletId, SqsWagerTransactionConsumer.name, body.messageId],
              )) as Array<{ wagers: number; status: string }>;
              expect(rows).toEqual([{ wagers: 0, status: 'pending' }]);
            } finally {
              failure.mockRestore();
            }
          },
        );
      });
    }, 30_000);

    it('accepts a pending WIN and its alias before ACK, then completes after the reference', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, walletId, ids, client }) => {
          const win = { ...body, data: { ...body.data, kind: 'WIN' } };
          const replay = {
            ...win,
            messageId: `win-replay-${randomUUID()}`,
            data: { ...win.data, idempotencyKey: `win-alias-${randomUUID()}` },
          };
          ids.push(replay.messageId);
          let deleted = 0;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand') {
                deleted++;
                if (deleted === 1) {
                  const rows = await orm.em
                    .fork()
                    .getConnection()
                    .execute(
                      `SELECT i.status AS inbox, t.status AS wager,
                       t.result_balance_amount::text AS snapshot,
                       (SELECT count(*)::int FROM wager_pending_reference_contexts c WHERE c.transaction_id = t.id) AS contexts,
                       (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
                       (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text AND o.event_type = 'WagerTransactionPendingReference') AS events,
                       (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger
                     FROM wager_transactions t JOIN inbox_messages i
                       ON i.consumer_name = ? AND i.message_id = ?
                     WHERE t.wallet_id = ? AND t.kind = 'WIN'`,
                      [
                        SqsWagerTransactionConsumer.name,
                        win.messageId,
                        walletId,
                      ],
                    );
                  expect(rows).toEqual([
                    {
                      inbox: 'processed',
                      wager: 'PENDING_REFERENCE',
                      snapshot: '100.00',
                      contexts: 1,
                      jobs: 1,
                      events: 1,
                      ledger: 0,
                    },
                  ]);
                }
              }
              return next(args);
            },
            { step: 'initialize', name: 'verifyPendingWinBeforeAck' },
          );
          await send(win);
          expect(await consumer.runOnce()).toBe(1);
          expect(deleted).toBe(1);
          await orm.em.getConnection().execute(
            `UPDATE outbox_messages SET published_at = clock_timestamp()
             WHERE event_type = 'WagerTransactionPendingReference'
               AND aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = ? AND kind = 'WIN')`,
            [walletId],
          );
          await send(replay);
          expect(await consumer.runOnce()).toBe(1);
          const aliases = await orm.em
            .fork()
            .getConnection()
            .execute(
              `SELECT k.transaction_id FROM wager_idempotency_keys k
             JOIN wager_transactions t ON t.id = k.transaction_id
             WHERE k.provider_id = ? AND k.idempotency_key = ? AND t.wallet_id = ?`,
              [win.data.providerId, replay.data.idempotencyKey, walletId],
            );
          expect(aliases).toEqual([{ transaction_id: expect.any(String) }]);
          const bet = {
            ...wagerEnvelope(
              `bet-${randomUUID()}`,
              walletId,
              win.data.playerId,
            ),
            data: {
              ...win.data,
              kind: 'BET',
              externalTransactionId: win.data.referenceExternalTransactionId,
              idempotencyKey: `bet-${randomUUID()}`,
              referenceExternalTransactionId: undefined,
            },
          };
          ids.push(bet.messageId);
          await send(bet);
          expect(await consumer.runOnce()).toBe(1);
          await new PendingReferenceRecoveryWorker(
            orm.em,
            createPendingReferenceWorkerOptions(new ConfigService({})),
          ).runBatch();
          const completedReplay = {
            ...replay,
            messageId: `win-complete-replay-${randomUUID()}`,
          };
          ids.push(completedReplay.messageId);
          await send(completedReplay);
          expect(await consumer.runOnce()).toBe(1);
          const rows = await orm.em
            .fork()
            .getConnection()
            .execute(
              `SELECT t.status, t.result_balance_amount::text AS snapshot,
               (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
               (SELECT count(*)::int FROM wager_pending_reference_contexts c WHERE c.transaction_id = t.id) AS contexts,
               (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger,
               (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text AND o.event_type = 'WagerTransactionProcessed') AS processed_events,
               (SELECT count(*)::int FROM wager_idempotency_keys k WHERE k.transaction_id = t.id) AS keys
             FROM wager_transactions t WHERE t.wallet_id = ? AND t.kind = 'WIN'`,
              [walletId],
            );
          expect(rows).toEqual([
            {
              status: 'PROCESSED',
              snapshot: '100.00',
              jobs: 0,
              contexts: 1,
              ledger: 1,
              processed_events: 1,
              keys: 2,
            },
          ]);
        },
      );
    }, 30000);

    for (const change of [
      { name: 'kind', path: '{data,kind}', value: 'REFUND' },
      { name: 'amount', path: '{data,money,amount}', value: '25.01' },
      { name: 'wallet', path: '{data,walletId}', value: randomUUID() },
      { name: 'provider', path: '{data,providerId}', value: 'other-provider' },
      { name: 'player', path: '{data,playerId}', value: randomUUID() },
      { name: 'currency', path: '{data,money,currency}', value: 'USD' },
      { name: 'round', path: '{data,roundId}', value: 'other-round' },
      { name: 'game', path: '{data,gameId}', value: 'other-game' },
      {
        name: 'external ID',
        path: '{data,externalTransactionId}',
        value: 'other-id',
      },
      {
        name: 'reference',
        path: '{data,referenceExternalTransactionId}',
        value: 'other-reference',
      },
      {
        name: 'transaction ID',
        path: '{data,transactionId}',
        value: randomUUID(),
      },
      { name: 'aggregate ID', path: '{aggregateId}', value: randomUUID() },
      { name: 'snapshot', path: '{data,resultBalance,amount}', value: '1.00' },
      { name: 'context', path: '', value: 'wrong-correlation' },
    ]) {
      it(`withholds WIN replay ACK for inconsistent historical ${change.name}`, async () => {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, ids, client }) => {
            const win = { ...body, data: { ...body.data, kind: 'WIN' } };
            const replay = {
              ...win,
              messageId: `win-invalid-${randomUUID()}`,
              data: {
                ...win.data,
                idempotencyKey: `win-alias-${randomUUID()}`,
              },
            };
            ids.push(replay.messageId);
            let deletes = 0;
            client.middlewareStack.add(
              (next, context) => async (args) => {
                if (context.commandName === 'DeleteMessageCommand') deletes++;
                return next(args);
              },
              { step: 'initialize', name: 'observeHistoricalReplayDelete' },
            );
            await send(win);
            expect(await consumer.runOnce()).toBe(1);
            const [transaction] = (await orm.em
              .getConnection()
              .execute(
                'SELECT id FROM wager_transactions WHERE wallet_id = ?',
                [walletId],
              )) as Array<{ id: string }>;
            if (change.name === 'context') {
              await orm.em
                .getConnection()
                .execute(
                  'UPDATE wager_pending_reference_contexts SET correlation_id = ? WHERE transaction_id = ?',
                  [change.value, transaction.id],
                );
            } else {
              await orm.em.getConnection().execute(
                `UPDATE outbox_messages
                 SET payload = jsonb_set(payload, ?::text[], to_jsonb(?::text))
                 WHERE aggregate_id = ? AND event_type = 'WagerTransactionPendingReference'`,
                [change.path, change.value, transaction.id],
              );
            }
            await send(replay);
            expect(await consumer.runOnce()).toBe(1);
            expect(deletes).toBe(1);
            const rows = await orm.em
              .fork()
              .getConnection()
              .execute(
                `SELECT i.status AS inbox, t.status AS wager, w.balance::text AS balance,
                (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.transaction_id = t.id) AS ledger,
                (SELECT count(*)::int FROM wager_pending_reference_jobs j WHERE j.transaction_id = t.id) AS jobs,
                (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = t.id::text AND o.event_type = 'WagerTransactionProcessed') AS completed,
                (SELECT count(*)::int FROM wager_idempotency_keys k WHERE k.provider_id = ? AND k.idempotency_key = ?) AS alias
               FROM wager_transactions t JOIN wallets w ON w.id = t.wallet_id
               JOIN inbox_messages i ON i.consumer_name = ? AND i.message_id = ?
               WHERE t.id = ?`,
                [
                  win.data.providerId,
                  replay.data.idempotencyKey,
                  SqsWagerTransactionConsumer.name,
                  replay.messageId,
                  transaction.id,
                ],
              );
            expect(rows).toEqual([
              {
                inbox: 'pending',
                wager: 'PENDING_REFERENCE',
                balance: '100.00',
                ledger: 0,
                jobs: 1,
                completed: 0,
                alias: 0,
              },
            ]);
          },
        );
      }, 30000);
    }

    it('does not ACK a previously processed duplicate when its pending history is inconsistent', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, walletId, client }) => {
          const win = { ...body, data: { ...body.data, kind: 'WIN' } };
          let deletes = 0;
          client.middlewareStack.add(
            (next, context) => async (args) => {
              if (context.commandName === 'DeleteMessageCommand') deletes++;
              return next(args);
            },
            { step: 'initialize', name: 'observeInvalidDuplicateDelete' },
          );
          await send(win);
          expect(await consumer.runOnce()).toBe(1);
          await send(win);
          expect(await consumer.runOnce()).toBe(1);
          expect(deletes).toBe(2);
          await orm.em.getConnection().execute(
            `UPDATE outbox_messages SET payload = jsonb_set(payload, '{data,kind}', '"REFUND"'::jsonb)
             WHERE aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = ?)`,
            [walletId],
          );
          await send(win);
          expect(await consumer.runOnce()).toBe(1);
          expect(deletes).toBe(2);
          const rows = await orm.em
            .getConnection()
            .execute(
              `SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
              [SqsWagerTransactionConsumer.name, win.messageId],
            );
          expect(rows).toEqual([{ status: 'processed' }]);
        },
      );
    }, 30000);

    for (const stage of ['context', 'outbox'] as const) {
      it(`rolls back WIN acceptance and withholds ACK if ${stage} persistence fails`, async () => {
        await withPendingFixture(
          orm,
          async ({ send, consumer, body, walletId, client }) => {
            const win = { ...body, data: { ...body.data, kind: 'WIN' } };
            let deleted = 0;
            client.middlewareStack.add(
              (next, context) => async (args) => {
                if (context.commandName === 'DeleteMessageCommand') deleted++;
                return next(args);
              },
              { step: 'initialize', name: `observeWinFailure-${stage}` },
            );
            let injected = false;
            const originalContext =
              MikroOrmWagerTransactionRepository.prototype
                .savePendingReferenceContext;
            const originalEvent = MikroOrmOutboxRepository.prototype.save;
            const failure =
              stage === 'context'
                ? spyOn(
                    MikroOrmWagerTransactionRepository.prototype,
                    'savePendingReferenceContext',
                  ).mockImplementationOnce(async function (
                    this: MikroOrmWagerTransactionRepository,
                    id,
                    context,
                  ) {
                    await originalContext.call(this, id, context);
                    injected = true;
                    throw new Error('injected context failure');
                  })
                : spyOn(
                    MikroOrmOutboxRepository.prototype,
                    'save',
                  ).mockImplementationOnce(async function (
                    this: MikroOrmOutboxRepository,
                    event,
                  ) {
                    await originalEvent.call(this, event);
                    await this['em'].flush();
                    injected = true;
                    throw new Error('injected outbox failure');
                  });
            try {
              await send(win);
              expect(await consumer.runOnce()).toBe(1);
              expect(injected).toBe(true);
              expect(deleted).toBe(0);
              const rows = await orm.em
                .fork()
                .getConnection()
                .execute(
                  `SELECT i.status,
                 (SELECT count(*)::int FROM wager_transactions t WHERE t.wallet_id = ?) AS wagers,
                 (SELECT count(*)::int FROM wallet_ledger_entries l WHERE l.wallet_id = ?) AS ledger,
                 (SELECT count(*)::int FROM outbox_messages o WHERE o.correlation_id = ?) AS events
               FROM inbox_messages i WHERE i.consumer_name = ? AND i.message_id = ?`,
                  [
                    walletId,
                    walletId,
                    win.messageId,
                    SqsWagerTransactionConsumer.name,
                    win.messageId,
                  ],
                );
              expect(rows).toEqual([
                { status: 'pending', wagers: 0, ledger: 0, events: 0 },
              ]);
            } finally {
              failure.mockRestore();
            }
          },
        );
      });
    }

    it('releases the FIFO group for the reference and the worker finishes after SQS ACK', async () => {
      await withPendingFixture(
        orm,
        async ({ send, consumer, body, walletId, ids }) => {
          const referenceId = body.data.referenceExternalTransactionId;
          const bet = {
            ...wagerEnvelope(
              `bet-${randomUUID()}`,
              walletId,
              body.data.playerId,
            ),
            data: {
              ...body.data,
              kind: 'BET',
              externalTransactionId: referenceId,
              idempotencyKey: `bet-${randomUUID()}`,
              referenceExternalTransactionId: undefined,
            },
          };
          ids.push(bet.messageId);
          await send(body);
          await send(bet);
          expect(await consumer.runOnce()).toBe(1);
          expect(await consumer.runOnce()).toBe(1);
          const worker = new PendingReferenceRecoveryWorker(
            orm.em,
            createPendingReferenceWorkerOptions(new ConfigService({})),
          );
          await worker.runBatch();
          const rows = (await orm.em
            .getConnection()
            .execute(
              `SELECT kind, status FROM wager_transactions WHERE wallet_id = ? ORDER BY kind`,
              [walletId],
            )) as Array<{ kind: string; status: string }>;
          expect(rows).toEqual([
            { kind: 'BET', status: 'PROCESSED' },
            { kind: 'REFUND', status: 'PROCESSED' },
          ]);
          const jobs = (await orm.em
            .getConnection()
            .execute(
              'SELECT count(*)::int AS count FROM wager_pending_reference_jobs j JOIN wager_transactions t ON t.id = j.transaction_id WHERE t.wallet_id = ?',
              [walletId],
            )) as Array<{ count: number }>;
          expect(jobs[0]?.count).toBe(0);
        },
      );
    }, 30_000);

    it('accepts a pending reference and its job atomically with the Inbox', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const walletId = randomUUID();
        const playerId = randomUUID();
        const messageId = `pending-${randomUUID()}`;
        await withCleanupPreservingError(
          'SQS pending reference integration test',
          async () => {
            await orm.em.getConnection().execute(
              `INSERT INTO wallets
               (id, player_id, currency, balance, version, created_at, updated_at)
               VALUES (?, ?, 'BRL', '100.00', 1, clock_timestamp(), clock_timestamp())`,
              [walletId, playerId],
            );
            const envelope = wagerEnvelope(messageId, walletId, playerId);
            const body = {
              ...envelope,
              data: {
                ...envelope.data,
                kind: 'REFUND',
                referenceExternalTransactionId: `missing-${randomUUID()}`,
              },
            };
            await queue.client.send(
              new SendMessageCommand({
                QueueUrl: queue.queueUrl,
                MessageBody: JSON.stringify(body),
                MessageGroupId: walletId,
                MessageDeduplicationId: randomUUID(),
              }),
            );
            const consumer = new SqsWagerTransactionConsumer(
              queue.client,
              orm.em,
              new ConfigService({
                SQS_CONSUMER_ENABLED: 'true',
                SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
                SQS_CONSUMER_MAX_BATCH_SIZE: '1',
                SQS_CONSUMER_POLL_INTERVAL_MS: '100',
                SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
                SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
                SQS_CONSUMER_LEASE_DURATION_MS: '120000',
                SQS_CONSUMER_RETRY_BASE_MS: '1000',
                SQS_CONSUMER_RETRY_MAX_MS: '1000',
              }),
            );
            expect(await consumer.runOnce()).toBe(1);
            const rows = (await orm.em.getConnection().execute(
              `SELECT t.status, t.result_balance_amount::text AS snapshot,
                      c.correlation_id, c.causation_id, i.status AS inbox_status,
                      j.status AS job_status,
                      (SELECT count(*)::int FROM outbox_messages o
                       WHERE o.aggregate_id = t.id::text
                         AND o.event_type = 'WagerTransactionPendingReference') AS pending_events,
                      (SELECT count(*)::int FROM wallet_ledger_entries l
                       WHERE l.transaction_id = t.id) AS ledger_count
               FROM wager_transactions t
               JOIN wager_pending_reference_contexts c ON c.transaction_id = t.id
               JOIN wager_pending_reference_jobs j ON j.transaction_id = t.id
               JOIN inbox_messages i ON i.consumer_name = ? AND i.message_id = ?
               WHERE t.wallet_id = ?`,
              [SqsWagerTransactionConsumer.name, messageId, walletId],
            )) as Array<{
              status: string;
              snapshot: string;
              correlation_id: string;
              causation_id: string | null;
              inbox_status: string;
              job_status: string;
              pending_events: number;
              ledger_count: number;
            }>;
            expect(rows).toEqual([
              {
                status: 'PENDING_REFERENCE',
                snapshot: '100.00',
                correlation_id: messageId,
                causation_id: null,
                inbox_status: 'processed',
                job_status: 'READY',
                pending_events: 1,
                ledger_count: 0,
              },
            ]);
          },
          async () =>
            cleanupSqsConsumerRecords(
              orm,
              walletId,
              playerId,
              SqsWagerTransactionConsumer.name,
              messageId,
            ),
        );
      });
    });

    it('processes, ACKs and deduplicates a real wager transaction message', async () => {
      await withTemporaryFifoQueue(async (dlq) =>
        withTemporaryFifoQueue(async (queue) => {
          await configureRedrive(queue, dlq.queueUrl);
          const playerId = randomUUID();
          const messageId = `msg-${randomUUID()}`;
          let walletId: string | undefined;

          await withCleanupPreservingError(
            'SQS wager consumer integration test',
            async () => {
              walletId = randomUUID();
              await orm.em.getConnection().execute(
                `INSERT INTO wallets
               (id, player_id, currency, balance, version, created_at, updated_at)
               VALUES (?, ?, 'BRL', '100.00', 1, clock_timestamp(), clock_timestamp())`,
                [walletId, playerId],
              );

              const envelope = wagerEnvelope(messageId, walletId, playerId);
              await queue.client.send(
                new SendMessageCommand({
                  QueueUrl: queue.queueUrl,
                  MessageBody: JSON.stringify(envelope),
                  MessageGroupId: walletId,
                  MessageDeduplicationId: randomUUID(),
                }),
              );

              const consumer = new SqsWagerTransactionConsumer(
                queue.client,
                orm.em,
                new ConfigService({
                  SQS_CONSUMER_ENABLED: 'true',
                  SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
                  SQS_CONSUMER_MAX_BATCH_SIZE: '10',
                  SQS_CONSUMER_POLL_INTERVAL_MS: '100',
                  SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
                  SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
                  SQS_CONSUMER_LEASE_DURATION_MS: '120000',
                  SQS_CONSUMER_RETRY_BASE_MS: '100',
                  SQS_CONSUMER_RETRY_MAX_MS: '1000',
                }),
              );
              const warnings = spyOn(consumer['logger'], 'warn');

              expect(await consumer.runOnce()).toBeGreaterThanOrEqual(1);

              const walletRows = (await orm.em
                .getConnection()
                .execute('SELECT balance FROM wallets WHERE id = ?', [
                  walletId,
                ])) as Array<{ balance: string }>;
              expect(walletRows[0]?.balance).toBe('75.00');

              const inboxRows = (await orm.em.getConnection().execute(
                `SELECT status, processed_at
                 FROM inbox_messages
                 WHERE consumer_name = ? AND message_id = ?`,
                [SqsWagerTransactionConsumer.name, messageId],
              )) as Array<{ status: string; processed_at: Date | null }>;
              expect(inboxRows).toHaveLength(1);
              expect(inboxRows[0]?.status).toBe('processed');
              expect(inboxRows[0]?.processed_at).not.toBeNull();

              await queue.client.send(
                new SendMessageCommand({
                  QueueUrl: queue.queueUrl,
                  MessageBody: JSON.stringify(envelope),
                  MessageGroupId: walletId,
                  MessageDeduplicationId: randomUUID(),
                }),
              );
              expect(await consumer.runOnce()).toBeGreaterThanOrEqual(1);

              const wagerRows = (await orm.em.getConnection().execute(
                `SELECT id
                 FROM wager_transactions
                 WHERE provider_id = 'provider-a'
                   AND external_transaction_id = ?`,
                [envelope.data.externalTransactionId],
              )) as Array<{ id: string }>;
              expect(wagerRows).toHaveLength(1);

              const conflictEnvelope = {
                ...envelope,
                data: {
                  ...envelope.data,
                  externalTransactionId: `conflict-${randomUUID()}`,
                },
              };
              await queue.client.send(
                new SendMessageCommand({
                  QueueUrl: queue.queueUrl,
                  MessageBody: JSON.stringify(conflictEnvelope),
                  MessageGroupId: walletId,
                  MessageDeduplicationId: randomUUID(),
                }),
              );
              expect(await consumer.runOnce()).toBeGreaterThanOrEqual(1);

              const conflictInbox = (await orm.em.getConnection().execute(
                `SELECT status
                 FROM inbox_messages
                 WHERE consumer_name = ? AND message_id = ?`,
                [SqsWagerTransactionConsumer.name, messageId],
              )) as Array<{ status: string }>;
              expect(conflictInbox).toHaveLength(1);
              expect(conflictInbox[0]?.status).toBe('processed');
              expect(warnings).toHaveBeenCalledWith(
                expect.objectContaining({
                  event: 'wager-consumer.permanent_error',
                  messageId,
                  reason: 'INBOX_PAYLOAD_CONFLICT',
                }),
              );
              expect(await consumer.runOnce()).toBe(1);
              await triggerRedrive(queue.client, queue.queueUrl);
              expect(await dlq.receiveMessage(5_000)).toBe(
                JSON.stringify(conflictEnvelope),
              );

              const financialRows = (await orm.em.getConnection().execute(
                `SELECT (SELECT balance::text FROM wallets WHERE id = ?) AS balance,
                      (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS transactions,
                      (SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id = ?) AS ledger`,
                [walletId, walletId, walletId],
              )) as Array<{
                balance: string;
                transactions: number;
                ledger: number;
              }>;
              expect(financialRows[0]).toEqual({
                balance: '75.00',
                transactions: 1,
                ledger: 1,
              });
            },
            async () => {
              await cleanupSqsConsumerRecords(
                orm,
                walletId,
                playerId,
                SqsWagerTransactionConsumer.name,
                messageId,
              );
            },
          );
        }),
      );
    }, 30_000);

    it('redrives a malformed message without exhausting later messages in the same FIFO group', async () => {
      await withTemporaryFifoQueue(async (dlq) =>
        withTemporaryFifoQueue(async (queue) => {
          await configureRedrive(queue, dlq.queueUrl);
          const body = '{malformed';
          const walletId = randomUUID();
          const playerId = randomUUID();
          const messageId = `following-${randomUUID()}`;
          const following = wagerEnvelope(messageId, walletId, playerId);
          const consumer = new SqsWagerTransactionConsumer(
            queue.client,
            orm.em,
            new ConfigService({
              SQS_CONSUMER_ENABLED: 'true',
              SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
              SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
              SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
            }),
          );
          await withCleanupPreservingError(
            'FIFO group redrive integration',
            async () => {
              for (const payload of [body, JSON.stringify(following)]) {
                await queue.client.send(
                  new SendMessageCommand({
                    QueueUrl: queue.queueUrl,
                    MessageBody: payload,
                    MessageGroupId: 'group',
                    MessageDeduplicationId: randomUUID(),
                  }),
                );
              }
              expect(await consumer.runOnce()).toBe(1);
              expect(await consumer.runOnce()).toBe(1);
              expect(await consumer.runOnce()).toBe(1);
              expect(await dlq.receiveMessage(5_000)).toBe(body);
              const rows = (await orm.em
                .getConnection()
                .execute(
                  `SELECT status FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
                  [SqsWagerTransactionConsumer.name, messageId],
                )) as Array<{ status: string }>;
              expect(rows).toEqual([{ status: 'processed' }]);
            },
            () =>
              cleanupSqsConsumerRecords(
                orm,
                undefined,
                playerId,
                SqsWagerTransactionConsumer.name,
                messageId,
              ),
          );
        }),
      );
    }, 30_000);

    it('persists retry after rollback and refuses an early redelivery before processing once', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const walletId = randomUUID();

        const playerId = randomUUID();
        const messageId = `retry-${randomUUID()}`;
        const envelope = wagerEnvelope(messageId, walletId, playerId);
        const sendEnvelope = async () =>
          queue.client.send(
            new SendMessageCommand({
              QueueUrl: queue.queueUrl,
              MessageBody: JSON.stringify(envelope),
              MessageGroupId: randomUUID(),
              MessageDeduplicationId: randomUUID(),
            }),
          );
        await withCleanupPreservingError(
          'consumer retry integration',
          async () => {
            await orm.em.getConnection().execute(
              `INSERT INTO wallets (id, player_id, currency, balance, version, created_at, updated_at)
             VALUES (?, ?, 'BRL', '100.00', 1, clock_timestamp(), clock_timestamp())`,
              [walletId, playerId],
            );
            const consumer = new SqsWagerTransactionConsumer(
              queue.client,
              orm.em,
              new ConfigService({
                SQS_CONSUMER_ENABLED: 'true',
                SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
                SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
                SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
                SQS_CONSUMER_RETRY_BASE_MS: '30000',
                SQS_CONSUMER_RETRY_MAX_MS: '30000',
              }),
            );
            const failure = spyOn(
              MikroOrmWalletRepository.prototype,
              'findByIdForUpdate',
            ).mockRejectedValueOnce(
              new Error('injected infrastructure failure'),
            );
            try {
              await sendEnvelope();
              expect(await consumer.runOnce()).toBe(1);
            } finally {
              failure.mockRestore();
            }
            const readState = async () =>
              (await orm.em.getConnection().execute(
                `SELECT status, receive_count, next_attempt_at > clock_timestamp() AS deferred, last_error,
                    (SELECT balance::text FROM wallets WHERE id = ?) AS balance,
                    (SELECT count(*)::int FROM wager_transactions WHERE wallet_id = ?) AS transactions,
                    (SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id = ?) AS ledger
             FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
                [
                  walletId,
                  walletId,
                  walletId,
                  SqsWagerTransactionConsumer.name,
                  messageId,
                ],
              )) as Array<{
                status: string;
                receive_count: number;
                deferred: boolean;
                last_error: string;
                balance: string;
                transactions: number;
                ledger: number;
              }>;
            expect((await readState())[0]).toMatchObject({
              status: 'pending',
              receive_count: 1,
              deferred: true,
              last_error: 'injected infrastructure failure',
              balance: '100.00',
              transactions: 0,
              ledger: 0,
            });
            await sendEnvelope();
            expect(await consumer.runOnce()).toBe(1);
            expect((await readState())[0]).toMatchObject({
              status: 'pending',
              receive_count: 1,
              deferred: true,
              balance: '100.00',
              transactions: 0,
              ledger: 0,
            });
            await orm.em.getConnection().execute(
              `UPDATE inbox_messages SET next_attempt_at = clock_timestamp() - interval '1 second'
             WHERE consumer_name = ? AND message_id = ?`,
              [SqsWagerTransactionConsumer.name, messageId],
            );
            await sendEnvelope();
            expect(await consumer.runOnce()).toBe(1);
            expect((await readState())[0]).toMatchObject({
              status: 'processed',
              receive_count: 2,
              balance: '75.00',
              transactions: 1,
              ledger: 1,
            });
          },
          () =>
            cleanupSqsConsumerRecords(
              orm,
              walletId,
              playerId,
              SqsWagerTransactionConsumer.name,
              messageId,
            ),
        );
      });
    }, 30_000);

    it('waits for an active PostgreSQL transaction to commit and ACK during shutdown', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const walletId = randomUUID();
        const playerId = randomUUID();
        const messageId = `shutdown-${randomUUID()}`;
        const envelope = wagerEnvelope(messageId, walletId, playerId);
        let release!: () => void;
        let locked!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const lockAcquired = new Promise<void>((resolve) => {
          locked = resolve;
        });
        await withCleanupPreservingError(
          'consumer shutdown integration',
          async () => {
            await orm.em.getConnection().execute(
              `INSERT INTO wallets (id, player_id, currency, balance, version, created_at, updated_at)
             VALUES (?, ?, 'BRL', '100.00', 1, clock_timestamp(), clock_timestamp())`,
              [walletId, playerId],
            );
            await queue.client.send(
              new SendMessageCommand({
                QueueUrl: queue.queueUrl,
                MessageBody: JSON.stringify(envelope),
                MessageGroupId: walletId,
                MessageDeduplicationId: randomUUID(),
              }),
            );
            const consumer = new SqsWagerTransactionConsumer(
              queue.client,
              orm.em,
              new ConfigService({
                SQS_CONSUMER_ENABLED: 'true',
                SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
                SQS_CONSUMER_MAX_BATCH_SIZE: '1',
                SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '15000',
              }),
            );
            const walletLookup = spyOn(
              MikroOrmWalletRepository.prototype,
              'findByIdForUpdate',
            );
            walletLookup.mockImplementationOnce(async function (
              this: MikroOrmWalletRepository,
              id: string,
            ) {
              walletLookup.mockRestore();
              const wallet = await this.findByIdForUpdate(id);
              locked();
              await gate;
              return wallet;
            });
            try {
              const cycle = consumer.runOnce();
              await lockAcquired;
              let stopped = false;
              const shutdown = consumer.beforeApplicationShutdown().then(() => {
                stopped = true;
              });
              await Promise.resolve();
              expect(stopped).toBe(false);
              const before = (await orm.em
                .getConnection()
                .execute('SELECT balance FROM wallets WHERE id = ?', [
                  walletId,
                ])) as Array<{ balance: string }>;
              expect(before[0]?.balance).toBe('100.00');
              release();
              expect(await cycle).toBe(1);
              await shutdown;
              expect(stopped).toBe(true);
              const after = (await orm.em.getConnection().execute(
                `SELECT w.balance, i.status FROM wallets w JOIN inbox_messages i
               ON i.consumer_name = ? AND i.message_id = ? WHERE w.id = ?`,
                [SqsWagerTransactionConsumer.name, messageId, walletId],
              )) as Array<{ balance: string; status: string }>;
              expect(after[0]).toEqual({
                balance: '75.00',
                status: 'processed',
              });
              const response = await queue.client.send(
                new ReceiveMessageCommand({
                  QueueUrl: queue.queueUrl,
                  WaitTimeSeconds: 0,
                }),
              );
              expect(response.Messages ?? []).toHaveLength(0);
            } finally {
              release();
              walletLookup.mockRestore();
            }
          },
          () =>
            cleanupSqsConsumerRecords(
              orm,
              walletId,
              playerId,
              SqsWagerTransactionConsumer.name,
              messageId,
            ),
        );
      });
    }, 30_000);

    it('commits a terminal missing-wallet outcome before acknowledging redelivery', async () => {
      await withTemporaryFifoQueue(async (queue) => {
        const walletId = randomUUID();
        const playerId = randomUUID();
        const messageId = `missing-${randomUUID()}`;
        const envelope = wagerEnvelope(messageId, walletId, playerId);
        const consumer = new SqsWagerTransactionConsumer(
          queue.client,
          orm.em,
          new ConfigService({
            SQS_CONSUMER_ENABLED: 'true',
            SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
            SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
          }),
        );
        await withCleanupPreservingError(
          'missing-wallet consumer integration',
          async () => {
            for (let i = 0; i < 2; i++) {
              await queue.client.send(
                new SendMessageCommand({
                  QueueUrl: queue.queueUrl,
                  MessageBody: JSON.stringify(envelope),
                  MessageGroupId: walletId,
                  MessageDeduplicationId: randomUUID(),
                }),
              );
              expect(await consumer.runOnce()).toBe(1);
            }
            const rows = (await orm.em
              .getConnection()
              .execute(
                `SELECT status, processed_at FROM inbox_messages WHERE consumer_name = ? AND message_id = ?`,
                [SqsWagerTransactionConsumer.name, messageId],
              )) as Array<{ status: string; processed_at: Date | null }>;
            expect(rows).toHaveLength(1);
            expect(rows[0]?.status).toBe('processed');
            expect(rows[0]?.processed_at).not.toBeNull();
          },
          () =>
            cleanupSqsConsumerRecords(
              orm,
              undefined,
              playerId,
              SqsWagerTransactionConsumer.name,
              messageId,
            ),
        );
      });
    });
  },
);

async function withPendingFixture(
  orm: MikroORM,
  operation: (fixture: {
    send: (body: object, group?: string) => Promise<void>;
    consumer: SqsWagerTransactionConsumer;
    body: ReturnType<typeof pendingEnvelope>;
    walletId: string;
    ids: string[];
    client: import('@aws-sdk/client-sqs').SQSClient;
    queueUrl: string;
    metrics: MetricsService;
  }) => Promise<void>,
): Promise<void> {
  await withTemporaryFifoQueue(async (queue) => {
    const walletId = randomUUID();
    const playerId = randomUUID();
    const body = pendingEnvelope(walletId, playerId);
    const ids = [body.messageId];
    const metrics = new MetricsService();
    const consumer = new SqsWagerTransactionConsumer(
      queue.client,
      orm.em,
      new ConfigService({
        SQS_CONSUMER_ENABLED: 'true',
        SQS_TRANSACTIONS_QUEUE_URL: queue.queueUrl,
        SQS_CONSUMER_MAX_BATCH_SIZE: '1',
        SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '1',
        SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '5000',
        SQS_CONSUMER_RETRY_BASE_MS: '1000',
        SQS_CONSUMER_RETRY_MAX_MS: '1000',
      }),
      metrics,
    );
    await withCleanupPreservingError(
      'pending consumer fixture',
      async () => {
        await orm.em.getConnection().execute(
          `INSERT INTO wallets (id, player_id, currency, balance, version, created_at, updated_at)
           VALUES (?, ?, 'BRL', '100.00', 1, clock_timestamp(), clock_timestamp())`,
          [walletId, playerId],
        );
        await operation({
          consumer,
          body,
          walletId,
          ids,
          client: queue.client,
          queueUrl: queue.queueUrl,
          metrics,
          send: async (message, group = walletId) => {
            await queue.client.send(
              new SendMessageCommand({
                QueueUrl: queue.queueUrl,
                MessageBody: JSON.stringify(message),
                MessageGroupId: group,
                MessageDeduplicationId: randomUUID(),
              }),
            );
          },
        });
      },
      async () => {
        for (const id of ids) {
          await cleanupSqsConsumerRecords(
            orm,
            walletId,
            playerId,
            SqsWagerTransactionConsumer.name,
            id,
          );
        }
      },
    );
  });
}

function pendingEnvelope(walletId: string, playerId: string) {
  const body = wagerEnvelope(`pending-${randomUUID()}`, walletId, playerId);
  return {
    ...body,
    data: {
      ...body.data,
      kind: 'REFUND',
      referenceExternalTransactionId: `missing-${randomUUID()}`,
    },
  };
}

function wagerEnvelope(messageId: string, walletId: string, playerId: string) {
  return {
    messageId,
    type: 'WagerTransactionRequested',
    occurredAt: new Date().toISOString(),
    data: {
      providerId: 'provider-a',
      externalTransactionId: `transaction-${randomUUID()}`,
      idempotencyKey: `provider-a:${randomUUID()}`,
      walletId,
      playerId,
      roundId: `round-${randomUUID()}`,
      gameId: 'fortune-chimp',
      kind: 'BET',
      money: { amount: '25.00', currency: 'BRL' },
    },
  };
}

async function cleanupSqsConsumerRecords(
  orm: MikroORM,
  walletId: string | undefined,
  playerId: string,
  consumerName: string,
  messageId: string,
): Promise<void> {
  const em = orm.em.fork({ clear: true });
  await em.transactional(async (txEm) => {
    const tx = txEm.getTransactionContext();
    if (!tx) throw new Error('Fixture cleanup requires a transaction');
    await txEm.getConnection().execute(
      `DELETE FROM inbox_messages
     WHERE consumer_name = ? AND message_id = ?`,
      [consumerName, messageId],
      'run',
      tx,
    );
    if (walletId) {
      await txEm.getConnection().execute(
        `DELETE FROM outbox_messages WHERE aggregate_id = ?
                OR aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = ?)`,
        [walletId, walletId],
        'run',
        tx,
      );
      await deleteTestLedgerEntries(txEm, walletId);
      await txEm.getConnection().execute(
        `DELETE FROM wager_idempotency_keys
       WHERE transaction_id IN (SELECT id FROM wager_transactions WHERE wallet_id = ?)`,
        [walletId],
        'run',
        tx,
      );
      await txEm
        .getConnection()
        .execute(
          'DELETE FROM wager_transactions WHERE wallet_id = ?',
          [walletId],
          'run',
          tx,
        );
      await txEm
        .getConnection()
        .execute('DELETE FROM wallets WHERE id = ?', [walletId], 'run', tx);
    } else {
      await txEm
        .getConnection()
        .execute(
          'DELETE FROM wallets WHERE player_id = ?',
          [playerId],
          'run',
          tx,
        );
    }
  });
}

async function configureRedrive(
  queue: { client: import('@aws-sdk/client-sqs').SQSClient; queueUrl: string },
  dlqUrl: string,
): Promise<void> {
  const attributes = await queue.client.send(
    new GetQueueAttributesCommand({
      QueueUrl: dlqUrl,
      AttributeNames: ['QueueArn'],
    }),
  );
  const arn = attributes.Attributes?.QueueArn;
  if (!arn) throw new Error('Temporary DLQ ARN is missing');
  await queue.client.send(
    new SetQueueAttributesCommand({
      QueueUrl: queue.queueUrl,
      Attributes: {
        RedrivePolicy: JSON.stringify({
          deadLetterTargetArn: arn,
          maxReceiveCount: 2,
        }),
      },
    }),
  );
}

async function triggerRedrive(
  client: import('@aws-sdk/client-sqs').SQSClient,
  queueUrl: string,
): Promise<void> {
  const result = await client.send(
    new ReceiveMessageCommand({
      QueueUrl: queueUrl,
      MaxNumberOfMessages: 1,
      WaitTimeSeconds: 2,
    }),
  );
  expect(result.Messages ?? []).toHaveLength(0);
}
