import { afterAll, beforeAll, describe, expect, it, spyOn } from 'bun:test';
import { ConfigService } from '@nestjs/config';
import { randomUUID } from 'node:crypto';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import {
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
import {
  readOptionalSqsIntegrationConfig,
  withTemporaryFifoQueue,
} from './helpers/localstack-sqs';
import { withCleanupPreservingError } from './helpers/with-cleanup-preserving-error';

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
              expect(warnings).toHaveBeenCalledWith({
                event: 'wager-consumer.permanent_error',
                error: 'Inbox payload conflict',
              });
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
  await em.getConnection().execute(
    `DELETE FROM inbox_messages
     WHERE consumer_name = ? AND message_id = ?`,
    [consumerName, messageId],
  );
  if (walletId) {
    await em.getConnection().execute(
      `DELETE FROM outbox_messages WHERE aggregate_id = ?
                OR aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = ?)`,
      [walletId, walletId],
    );
    await em
      .getConnection()
      .execute('DELETE FROM wallet_ledger_entries WHERE wallet_id = ?', [
        walletId,
      ]);
    await em
      .getConnection()
      .execute('DELETE FROM wager_transactions WHERE wallet_id = ?', [
        walletId,
      ]);
    await em
      .getConnection()
      .execute('DELETE FROM wallets WHERE id = ?', [walletId]);
  } else {
    await em
      .getConnection()
      .execute('DELETE FROM wallets WHERE player_id = ?', [playerId]);
  }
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
