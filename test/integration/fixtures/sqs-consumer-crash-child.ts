import { ConfigService } from '@nestjs/config';
import { MikroORM } from '@mikro-orm/postgresql';

import config from '../../../mikro-orm.config';
import { SqsWagerTransactionConsumer } from '../../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';
import { createLocalStackSqsClient } from '../helpers/localstack-sqs';
import { readIntegrationDatabaseConfig } from '../helpers/integration-database';

async function main(): Promise<void> {
  const queueUrl = process.argv[2];
  if (!queueUrl) throw new Error('Queue URL is required');
  const database = readIntegrationDatabaseConfig();
  const orm = await MikroORM.init({
    ...config,
    host: database.host,
    port: database.port,
    dbName: database.databaseName,
    user: database.user,
    password: database.password,
  });
  const client = createLocalStackSqsClient();
  try {
    client.middlewareStack.add(
      (next, context) => async (args) => {
        if (context.commandName === 'DeleteMessageCommand') {
          const input: unknown = args.input;
          if (
            typeof input !== 'object' ||
            input === null ||
            !('ReceiptHandle' in input) ||
            typeof input.ReceiptHandle !== 'string'
          ) {
            throw new Error('DeleteMessage receipt handle is missing');
          }
          process.stdout.write(
            `CONSUMER_COMMITTED ${JSON.stringify({ receipt: input.ReceiptHandle })}\n`,
          );
          process.stdin.resume();
          await new Promise<void>((resolve) =>
            process.stdin.once('end', resolve),
          );
        }
        return next(args);
      },
      { step: 'initialize', name: 'pauseBeforeAcknowledgement' },
    );
    const consumer = new SqsWagerTransactionConsumer(
      client,
      orm.em,
      new ConfigService({
        SQS_CONSUMER_ENABLED: 'true',
        SQS_TRANSACTIONS_QUEUE_URL: queueUrl,
        SQS_CONSUMER_MAX_BATCH_SIZE: '1',
        SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS: '30',
        SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS: '30000',
      }),
    );
    await consumer.runOnce();
  } finally {
    client.destroy();
    await orm.close();
  }
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.stack : String(error));
  process.exitCode = 1;
});
