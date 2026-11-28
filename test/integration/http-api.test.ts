import { afterAll, beforeAll, describe, expect, it, spyOn } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { Test } from '@nestjs/testing';
import { ConsoleLogger } from '@nestjs/common';
import type { INestApplication } from '@nestjs/common';
import { MikroOrmModule } from '@mikro-orm/nestjs';
import { ReflectMetadataProvider } from '@mikro-orm/decorators/legacy';
import { MikroORM, PostgreSqlDriver } from '@mikro-orm/postgresql';
import { ConnectionException, DeadlockException } from '@mikro-orm/core';
import { SQSClient, SendMessageCommand } from '@aws-sdk/client-sqs';
import { ConfigService } from '@nestjs/config';
import type { EntityManager } from '@mikro-orm/postgresql';

import { WalletEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet.entity';
import { WalletLedgerEntryEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wallet-ledger-entry.entity';
import { WagerTransactionEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/wager-transaction.entity';
import { InboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/inbox-message.entity';
import { OutboxMessageEntity } from '../../src/infrastructure/persistence/mikro-orm/entities/outbox-message.entity';
import { HttpApiModule } from '../../src/presentation/http/http-api.module';
import { MetricsModule } from '../../src/observability/metrics.module';
import { HealthModule } from '../../src/health/health.module';
import { SqsWagerTransactionConsumer } from '../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';
import { MetricsController } from '../../src/observability/metrics.controller';
import { MetricsService } from '../../src/observability/metrics.service';
import { withTemporaryFifoQueue } from './helpers/localstack-sqs';
import { ProcessWagerTransactionUseCase } from '../../src/application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { deleteTestLedgerEntries } from './helpers/ledger-cleanup';
import { readOptionalIntegrationDatabaseConfig } from './helpers/integration-database';

const config = readOptionalIntegrationDatabaseConfig();

describe.skipIf(!config)('HTTP API PostgreSQL integration', () => {
  let app: INestApplication;
  let orm: MikroORM;
  let baseUrl: string;
  const wallets: string[] = [];

  beforeAll(async () => {
    if (!config) throw new Error('Integration database configuration required');
    const module = await Test.createTestingModule({
      imports: [
        MikroOrmModule.forRoot({
          driver: PostgreSqlDriver,
          host: config.host,
          port: config.port,
          dbName: config.databaseName,
          user: config.user,
          password: config.password,
          entities: [
            WalletEntity,
            WalletLedgerEntryEntity,
            WagerTransactionEntity,
            InboxMessageEntity,
            OutboxMessageEntity,
          ],
          metadataProvider: ReflectMetadataProvider,
        }),
        HttpApiModule,
        MetricsModule,
        HealthModule,
      ],
    })
      .overrideProvider(SqsWagerTransactionConsumer)
      .useValue({})
      .compile();
    app = module.createNestApplication();
    await app.listen(0, '127.0.0.1');
    baseUrl = await app.getUrl();
    orm = app.get(MikroORM);
  });

  afterAll(async () => {
    if (orm) {
      for (const id of wallets) {
        await orm.em.fork().transactional(async (em) => {
          await execute(
            em,
            `DELETE FROM outbox_messages WHERE aggregate_id = ?
             OR aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = ?)`,
            [id, id],
          );
          await deleteTestLedgerEntries(em, id);
          await execute(
            em,
            `DELETE FROM wager_idempotency_keys
             WHERE transaction_id IN (SELECT id FROM wager_transactions WHERE wallet_id = ?)`,
            [id],
          );
          await execute(
            em,
            'DELETE FROM wager_transactions WHERE wallet_id = ?',
            [id],
          );
          await execute(em, 'DELETE FROM wallets WHERE id = ?', [id]);
        });
      }
    }
    await app?.close();
  });

  async function request(
    path: string,
    options: {
      method?: string;
      body?: unknown;
      key?: string;
      correlationId?: string;
    } = {},
  ) {
    const headers: Record<string, string> = {};
    if (options.body !== undefined)
      headers['content-type'] = 'application/json';
    if (options.key !== undefined) headers['idempotency-key'] = options.key;
    if (options.correlationId !== undefined)
      headers['x-correlation-id'] = options.correlationId;
    const response = await fetch(`${baseUrl}${path}`, {
      method: options.method ?? 'GET',
      headers,
      body:
        options.body === undefined ? undefined : JSON.stringify(options.body),
    });
    return { status: response.status, body: await response.json() };
  }

  async function openWallet(amount = '100.00') {
    const playerId = randomUUID();
    const result = await request('/wallets', {
      method: 'POST',
      body: { playerId, initialBalance: { amount, currency: 'BRL' } },
    });
    expect(result.status).toBe(201);
    const body = result.body as {
      id: string;
      playerId: string;
      version: number;
    };
    wallets.push(body.id);
    return { id: body.id, playerId, body };
  }

  function wager(
    walletId: string,
    playerId: string,
    overrides: Record<string, unknown> = {},
  ) {
    return {
      providerId: 'provider-http',
      externalTransactionId: randomUUID(),
      walletId,
      playerId,
      roundId: 'round-http',
      gameId: 'game-http',
      kind: 'BET',
      money: { amount: '25.00', currency: 'BRL' },
      ...overrides,
    };
  }

  it('creates a wallet and its OPENING atomically and reports duplicates as conflict', async () => {
    const wallet = await openWallet();
    expect(wallet.body.playerId).toBe(wallet.playerId);
    expect(wallet.body.version).toBe(1);
    const rows = (await orm.em
      .fork()
      .getConnection()
      .execute(
        `SELECT w.balance::text, t.kind, l.direction, l.amount::text
       FROM wallets w JOIN wager_transactions t ON t.wallet_id = w.id
       JOIN wallet_ledger_entries l ON l.transaction_id = t.id
       WHERE w.id = ?`,
        [wallet.id],
      )) as Array<Record<string, unknown>>;
    expect(rows).toEqual([
      {
        balance: '100.00',
        kind: 'OPENING',
        direction: 'CREDIT',
        amount: '100.00',
      },
    ]);
    const duplicate = await request('/wallets', {
      method: 'POST',
      body: {
        playerId: wallet.playerId,
        initialBalance: { amount: '1.00', currency: 'BRL' },
      },
    });
    expect(duplicate.status).toBe(409);
    expect(duplicate.body).toEqual({
      code: 'INVALID_WALLET',
      message: 'A wallet already exists for this player and currency',
    });
    const found = await request(`/wallets/${wallet.id}`);
    expect(found.status).toBe(200);
    expect(found.body).toEqual({
      id: wallet.id,
      playerId: wallet.playerId,
      balance: { amount: '100.00', currency: 'BRL' },
      version: 1,
    });
  });

  it('validates monetary inputs at wallet creation', async () => {
    for (const initialBalance of [
      { amount: '100', currency: 'BRL' },
      { amount: '100.00', currency: 'ZZZ' },
    ]) {
      const response = await request('/wallets', {
        method: 'POST',
        body: { playerId: randomUUID(), initialBalance },
      });

      expect(response.status).toBe(400);
      expect(response.body).toMatchObject({ code: 'INVALID_MONEY' });
    }
  });

  it('enforces decimal strings and ISO currency on both money input contracts', async () => {
    const wallet = await openWallet();
    const invalidValues: unknown[] = [
      { amount: '', currency: 'BRL' },
      { amount: 'NaN', currency: 'BRL' },
      { amount: 'Infinity', currency: 'BRL' },
      { amount: '-Infinity', currency: 'BRL' },
      { amount: '1e2', currency: 'BRL' },
      { amount: '-1.00', currency: 'BRL' },
      { amount: '1.001', currency: 'BRL' },
      { amount: '1.0', currency: 'BRL' },
      { amount: 1, currency: 'BRL' },
      { amount: '1.00', currency: 'brl' },
      { amount: '1.00', currency: 'ZZZ' },
    ];
    for (const money of invalidValues) {
      const creation = await request('/wallets', {
        method: 'POST',
        body: { playerId: randomUUID(), initialBalance: money },
      });
      expect(creation.status).toBe(400);
      expect(creation.body).toMatchObject({ code: 'INVALID_MONEY' });
      const processing = await request('/wagering/transactions', {
        method: 'POST',
        body: wager(wallet.id, wallet.playerId, { money }),
        key: randomUUID(),
      });
      expect(processing.status).toBe(400);
      expect(processing.body).toMatchObject({ code: 'INVALID_MONEY' });
    }

    const playerId = randomUUID();
    const creation = await request('/wallets', {
      method: 'POST',
      body: { playerId, initialBalance: { amount: '100.00', currency: 'USD' } },
    });
    expect(creation.status).toBe(201);
    const created = creation.body as { id: string };
    wallets.push(created.id);
    expect(creation.body).toMatchObject({
      balance: { amount: '100.00', currency: 'USD' },
    });
    const processing = await request('/wagering/transactions', {
      method: 'POST',
      body: wager(created.id, playerId, {
        money: { amount: '0.10', currency: 'USD' },
      }),
      key: randomUUID(),
    });
    expect(processing.status).toBe(200);
    expect(processing.body).toMatchObject({
      balance: { amount: '99.90', currency: 'USD' },
    });
  });

  it('exposes real dependency readiness and records transaction metrics and correlation', async () => {
    const health = await request('/health/ready');
    expect(health.status).toBe(200);
    expect(health.body).toEqual({
      status: 'ready',
      checks: { database: 'up', sqs: 'up' },
    });
    const wallet = await openWallet();
    const baseline = (await request('/metrics')).body as {
      transactionsByStatus: Record<string, number>;
      duplicates: number;
      processingLatency: { count: number };
      dlqMessages: number;
      outboxLagSeconds: number;
    };
    const input = wager(wallet.id, wallet.playerId);
    const key = randomUUID();
    const correlationId = randomUUID();
    const logs = spyOn(ConsoleLogger.prototype, 'log');
    try {
      const first = await request('/wagering/transactions', {
        method: 'POST',
        body: input,
        key,
        correlationId,
      });
      expect(first.status).toBe(200);
      expect(logs).toHaveBeenCalledWith(
        expect.objectContaining({
          event: 'http.wager.completed',
          correlationId,
          walletId: wallet.id,
          providerId: input.providerId,
          transactionId: (first.body as { transactionId: string })
            .transactionId,
        }),
      );
      const stored = (await orm.em
        .fork()
        .getConnection()
        .execute(
          'SELECT correlation_id FROM outbox_messages WHERE aggregate_id = ?',
          [(first.body as { transactionId: string }).transactionId],
        )) as Array<{ correlation_id: string }>;
      expect(stored[0].correlation_id).toBe(correlationId);
      const replay = await request('/wagering/transactions', {
        method: 'POST',
        body: input,
        key,
      });
      expect(replay.status).toBe(200);
      const rejected = await request('/wagering/transactions', {
        method: 'POST',
        key: randomUUID(),
        body: wager(wallet.id, wallet.playerId, {
          money: { amount: '1000.00', currency: 'BRL' },
        }),
      });

      expect(rejected.status).toBe(422);
    } finally {
      logs.mockRestore();
    }
    const response = await request('/metrics');
    expect(response.status).toBe(200);
    const metrics = response.body as typeof baseline;
    expect(metrics.transactionsByStatus.PROCESSED).toBe(
      (baseline.transactionsByStatus.PROCESSED ?? 0) + 1,
    );
    expect(metrics.transactionsByStatus.REJECTED).toBe(
      (baseline.transactionsByStatus.REJECTED ?? 0) + 1,
    );
    expect(metrics.duplicates).toBe(baseline.duplicates + 1);
    expect(metrics.processingLatency.count).toBe(
      baseline.processingLatency.count + 3,
    );
    expect(metrics.dlqMessages).toBeGreaterThanOrEqual(0);
    expect(metrics.outboxLagSeconds).toBeGreaterThanOrEqual(0);
  });

  it('returns 503 from readiness when a dependency fails', async () => {
    const connection = orm.em.getConnection();
    const database = spyOn(connection, 'execute').mockRejectedValueOnce(
      new Error('database offline'),
    );
    try {
      const result = await request('/health/ready');
      expect(result.status).toBe(503);
      expect(result.body).toEqual({
        status: 'not_ready',
        checks: { database: 'down', sqs: 'up' },
      });
    } finally {
      database.mockRestore();
    }
    const sqs = spyOn(app.get(SQSClient), 'send').mockImplementationOnce(() =>
      Promise.reject(new Error('SQS offline')),
    );
    try {
      const result = await request('/health/ready');
      expect(result.status).toBe(503);
      expect(result.body).toEqual({
        status: 'not_ready',
        checks: { database: 'up', sqs: 'down' },
      });
    } finally {
      sqs.mockRestore();
    }
    expect((await request('/health/live')).status).toBe(200);
  });

  it('reads DLQ depth from SQS and lag from persisted outbox entries', async () => {
    const wallet = await openWallet();
    await orm.em
      .getConnection()
      .execute(
        "UPDATE outbox_messages SET created_at = clock_timestamp() - interval '90 seconds' WHERE aggregate_id = ?",
        [wallet.id],
      );
    await withTemporaryFifoQueue(async (queue) => {
      await queue.client.send(
        new SendMessageCommand({
          QueueUrl: queue.queueUrl,
          MessageBody: 'fixture',
          MessageGroupId: 'fixture',
          MessageDeduplicationId: randomUUID(),
        }),
      );
      const metrics = new MetricsController(
        new MetricsService(),
        orm.em,
        queue.client,
        new ConfigService({ SQS_TRANSACTIONS_DLQ_URL: queue.queueUrl }),
      );
      const result = await metrics.getMetrics();
      expect(result.dlqMessages).toBe(1);
      expect(result.outboxLagSeconds).toBeGreaterThanOrEqual(90);
    });
  });

  it('reports a conflict when two wallet openings race', async () => {
    const playerId = randomUUID();
    const input = {
      playerId,
      initialBalance: { amount: '10.00', currency: 'BRL' },
    };
    const results = await Promise.all([
      request('/wallets', { method: 'POST', body: input }),
      request('/wallets', { method: 'POST', body: input }),
    ]);
    const success = results.find((result) => result.status === 201);
    if (success) wallets.push((success.body as { id: string }).id);
    expect(
      results.map((result) => result.status).sort((a, b) => a - b),
    ).toEqual([201, 409]);
  });

  it('processes and replays BET over HTTP and scopes queries by provider', async () => {
    const wallet = await openWallet();
    const input = wager(wallet.id, wallet.playerId);
    const key = `key-${randomUUID()}`;
    const first = await request('/wagering/transactions', {
      method: 'POST',
      body: { ...input, idempotencyKey: 'ignored-body-key' },
      key,
    });
    expect(first.status).toBe(200);
    const firstBody = first.body as {
      transactionId: string;
      status: string;
      balance: { amount: string; currency: string };
      idempotentReplay: boolean;
    };
    expect(firstBody).toMatchObject({
      status: 'PROCESSED',
      balance: { amount: '75.00', currency: 'BRL' },
      idempotentReplay: false,
    });
    const replay = await request('/wagering/transactions', {
      method: 'POST',
      body: input,
      key,
    });
    expect(replay.status).toBe(200);
    expect(replay.body).toEqual({ ...firstBody, idempotentReplay: true });
    const conflict = await request('/wagering/transactions', {
      method: 'POST',
      body: { ...input, money: { amount: '30.00', currency: 'BRL' } },
      key,
    });
    expect(conflict.status).toBe(409);
    expect(conflict.body).toMatchObject({ code: 'IDEMPOTENCY_CONFLICT' });
    const externalConflict = await request('/wagering/transactions', {
      method: 'POST',
      body: { ...input, money: { amount: '30.00', currency: 'BRL' } },
      key: randomUUID(),
    });
    expect(externalConflict.status).toBe(409);
    expect(externalConflict.body).toMatchObject({
      code: 'EXTERNAL_TRANSACTION_CONFLICT',
    });
    const byId = await request(
      `/wagering/transactions/${firstBody.transactionId}`,
    );
    const byProvider = await request(
      `/providers/${input.providerId}/wagering/transactions/${input.externalTransactionId}`,
    );
    expect(byId.status).toBe(200);
    expect(byProvider.status).toBe(200);
    expect(byProvider.body).toEqual(byId.body);
    const otherProvider = await request(
      `/providers/other-provider/wagering/transactions/${input.externalTransactionId}`,
    );
    expect(otherProvider.status).toBe(404);
    expect(otherProvider.body).toMatchObject({
      code: 'WAGER_TRANSACTION_NOT_FOUND',
    });
    const second = await request('/wagering/transactions', {
      method: 'POST',
      body: { ...input, providerId: 'other-provider' },
      key,
    });
    expect(second.status).toBe(200);
    const secondId = (second.body as { transactionId: string }).transactionId;
    expect(secondId).not.toBe(firstBody.transactionId);
    const scoped = await request(
      `/providers/other-provider/wagering/transactions/${input.externalTransactionId}`,
    );
    expect(scoped.body).toMatchObject({
      transactionId: secondId,
      providerId: 'other-provider',
    });
  });

  it('rejects missing and invalid idempotency keys and malformed requests', async () => {
    const wallet = await openWallet();
    const body = wager(wallet.id, wallet.playerId);
    for (const key of [undefined, '', 'x'.repeat(256)]) {
      const result = await request('/wagering/transactions', {
        method: 'POST',
        body,
        key,
      });
      expect(result.status).toBe(400);
      expect(result.body).toMatchObject({ code: 'INVALID_IDEMPOTENCY_KEY' });
    }
    const invalid = await request('/wagering/transactions', {
      method: 'POST',
      body: { ...body, kind: 'OPENING' },
      key: 'valid-key',
    });
    expect(invalid.status).toBe(400);
    expect(invalid.body).toMatchObject({
      code: 'INVALID_WAGER_TRANSACTION_INPUT',
    });
    for (const money of [
      { amount: '25.5', currency: 'BRL' },
      { amount: '25.00', currency: 'ZZZ' },
    ]) {
      const invalidMoney = await request('/wagering/transactions', {
        method: 'POST',
        body: { ...body, money },
        key: randomUUID(),
      });
      expect(invalidMoney.status).toBe(400);
      expect(invalidMoney.body).toMatchObject({ code: 'INVALID_MONEY' });
    }
  });

  it('distinguishes transient infrastructure failures without exposing internal details', async () => {
    const wallet = await openWallet();
    const useCase = app.get(ProcessWagerTransactionUseCase);
    const spy = spyOn(useCase, 'execute').mockRejectedValueOnce(
      new ConnectionException(new Error('secret database details')),
    );
    const metrics = app.get(MetricsService);
    const lockConflicts = metrics.snapshot().lockConflicts;
    try {
      const result = await request('/wagering/transactions', {
        method: 'POST',
        body: wager(wallet.id, wallet.playerId),
        key: randomUUID(),
      });
      expect(result.status).toBe(503);
      expect(result.body).toEqual({
        code: 'INFRASTRUCTURE_UNAVAILABLE',
        message: 'Service temporarily unavailable',
      });
      spy.mockRejectedValueOnce(
        new DeadlockException(new Error('database details')),
      );
      const lockFailure = await request('/wagering/transactions', {
        method: 'POST',
        body: wager(wallet.id, wallet.playerId),
        key: randomUUID(),
      });
      expect(lockFailure.status).toBe(503);
      expect(metrics.snapshot().lockConflicts).toBe(lockConflicts + 1);
    } finally {
      spy.mockRestore();
    }
  });

  it('returns pending WIN and rejected BET without changing the balance or ledger', async () => {
    const wallet = await openWallet();
    const pendingKey = randomUUID();
    const pendingBody = wager(wallet.id, wallet.playerId, {
      kind: 'WIN',
      referenceExternalTransactionId: 'not-yet-received',
    });
    const pending = await request('/wagering/transactions', {
      method: 'POST',
      body: pendingBody,
      key: pendingKey,
    });
    expect(pending.status).toBe(202);
    expect(pending.body).toMatchObject({
      status: 'PENDING_REFERENCE',
      balance: { amount: '100.00', currency: 'BRL' },
    });
    const pendingReplay = await request('/wagering/transactions', {
      method: 'POST',
      body: pendingBody,
      key: pendingKey,
    });
    expect(pendingReplay.status).toBe(202);
    expect(pendingReplay.body).toMatchObject({ idempotentReplay: true });
    const rejectionKey = randomUUID();
    const rejectionBody = wager(wallet.id, wallet.playerId, {
      money: { amount: '200.00', currency: 'BRL' },
    });
    const rejected = await request('/wagering/transactions', {
      method: 'POST',
      body: rejectionBody,
      key: rejectionKey,
    });
    expect(rejected.status).toBe(422);
    expect(rejected.body).toMatchObject({
      status: 'REJECTED',
      failureCode: 'INSUFFICIENT_FUNDS',
      balance: { amount: '100.00', currency: 'BRL' },
    });
    const rejectionReplay = await request('/wagering/transactions', {
      method: 'POST',
      body: rejectionBody,
      key: rejectionKey,
    });
    expect(rejectionReplay.status).toBe(422);
    expect(rejectionReplay.body).toMatchObject({
      failureCode: 'INSUFFICIENT_FUNDS',
      idempotentReplay: true,
    });
    const ledger = await request(`/wallets/${wallet.id}/ledger`);
    expect((ledger.body as { items: unknown[] }).items).toHaveLength(1);
  });

  it('paginates the ledger deterministically and rejects invalid or foreign cursors', async () => {
    const wallet = await openWallet();
    for (let index = 0; index < 3; index++) {
      const result = await request('/wagering/transactions', {
        method: 'POST',
        body: wager(wallet.id, wallet.playerId),
        key: randomUUID(),
      });
      expect(result.status).toBe(200);
    }
    const ids: string[] = [];
    let cursor: string | null = null;
    do {
      const result = await request(
        `/wallets/${wallet.id}/ledger?limit=1${cursor ? `&cursor=${cursor}` : ''}`,
      );
      expect(result.status).toBe(200);
      const page = result.body as {
        items: Array<{ id: string }>;
        nextCursor: string | null;
      };
      expect(page.items).toHaveLength(1);
      ids.push(page.items[0]!.id);
      cursor = page.nextCursor;
      if (cursor && ids.length === 1) {
        const other = await openWallet('0.00');
        expect(
          (await request(`/wallets/${other.id}/ledger?cursor=${cursor}`))
            .status,
        ).toBe(400);
      }
    } while (cursor);
    expect(ids).toHaveLength(4);
    expect(new Set(ids).size).toBe(4);
    for (const query of ['cursor=invalid', 'limit=0', 'limit=101']) {
      expect(
        (await request(`/wallets/${wallet.id}/ledger?${query}`)).status,
      ).toBe(400);
    }
  });

  it('preserves PostgreSQL microseconds and orders entries with identical timestamps by id', async () => {
    const wallet = await openWallet('0.00');
    const ids = [randomUUID(), randomUUID(), randomUUID()].sort();
    await orm.em.fork().transactional(async (em) => {
      for (let index = 0; index < 3; index++) {
        const transactionId = randomUUID();
        await execute(
          em,
          `INSERT INTO wager_transactions
           (id, provider_id, external_transaction_id, idempotency_key, payload_hash,
            wallet_id, player_id, round_id, game_id, kind, status, amount, currency, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'round', 'game', 'WIN', 'PROCESSED', 1, 'BRL', now())`,
          [
            transactionId,
            randomUUID(),
            randomUUID(),
            randomUUID(),
            'a'.repeat(64),
            wallet.id,
            wallet.playerId,
          ],
        );
        await execute(
          em,
          `INSERT INTO wallet_ledger_entries
           (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, created_at)
           VALUES (?, ?, ?, 'CREDIT', 1, 'BRL', ?, ?, ?::timestamptz)`,
          [
            index === 2 ? ids[0] : ids[index + 1],
            wallet.id,
            transactionId,
            `${index}.00`,
            `${index + 1}.00`,
            index === 2
              ? '2026-01-01T00:00:00.123457Z'
              : '2026-01-01T00:00:00.123456Z',
          ],
        );
      }
      await execute(
        em,
        'UPDATE wallets SET balance = 3, version = 4 WHERE id = ?',
        [wallet.id],
      );
    });
    const received: string[] = [];
    let cursor: string | null = null;
    do {
      const result = await request(
        `/wallets/${wallet.id}/ledger?limit=1${cursor ? `&cursor=${cursor}` : ''}`,
      );
      expect(result.status).toBe(200);
      const page = result.body as {
        items: Array<{ id: string }>;
        nextCursor: string | null;
      };
      received.push(page.items[0]!.id);
      cursor = page.nextCursor;
    } while (cursor);
    expect(received).toEqual([ids[1], ids[2], ids[0]]);
  });

  it('reconciles consistent and divergent wallets without writing financial data', async () => {
    const wallet = await openWallet();
    const consistent = await request(`/wallets/${wallet.id}/reconciliation`, {
      method: 'POST',
    });
    expect(consistent.status).toBe(200);
    expect(consistent.body).toEqual({
      walletId: wallet.id,
      storedBalance: { amount: '100.00', currency: 'BRL' },
      calculatedBalance: { amount: '100.00', currency: 'BRL' },
      difference: { amount: '0.00', currency: 'BRL' },
      consistent: true,
      checkedEntries: 1,
    });
    await orm.em
      .fork()
      .getConnection()
      .execute('UPDATE wallets SET balance = ? WHERE id = ?', [
        '99.00',
        wallet.id,
      ]);
    const snapshot = async () =>
      orm.em
        .fork()
        .getConnection()
        .execute(
          `SELECT w.balance::text, w.version, w.updated_at,
           (SELECT jsonb_agg(to_jsonb(l) ORDER BY l.id) FROM wallet_ledger_entries l WHERE l.wallet_id = w.id) AS ledger,
           (SELECT count(*)::int FROM outbox_messages o WHERE o.aggregate_id = w.id::text
             OR o.aggregate_id IN (SELECT id::text FROM wager_transactions WHERE wallet_id = w.id)) AS outbox
         FROM wallets w WHERE w.id = ?`,
          [wallet.id],
        );
    const before = await snapshot();
    const metricsBefore = (await request('/metrics')).body as {
      reconciliationDivergences: number;
    };
    const warning = spyOn(ConsoleLogger.prototype, 'warn');
    let divergent: Awaited<ReturnType<typeof request>>;
    try {
      divergent = await request(`/wallets/${wallet.id}/reconciliation`, {
        method: 'POST',
      });
      expect(warning).toHaveBeenCalledWith(
        expect.objectContaining({
          event: 'wallet.reconciliation.divergence',
          walletId: wallet.id,
          checkedEntries: 1,
          correlationId: expect.any(String),
        }),
      );
    } finally {
      warning.mockRestore();
    }
    const metricsAfter = (await request('/metrics')).body as {
      reconciliationDivergences: number;
    };
    expect(metricsAfter.reconciliationDivergences).toBe(
      metricsBefore.reconciliationDivergences + 1,
    );
    expect(divergent.status).toBe(200);
    expect(divergent.body).toMatchObject({
      storedBalance: { amount: '99.00', currency: 'BRL' },
      calculatedBalance: { amount: '100.00', currency: 'BRL' },
      difference: { amount: '-1.00', currency: 'BRL' },
      consistent: false,
      checkedEntries: 1,
    });
    expect(await snapshot()).toEqual(before);
  });

  it('returns 404 for absent resources and 400 for invalid IDs', async () => {
    const id = randomUUID();
    for (const path of [
      `/wallets/${id}`,
      `/wallets/${id}/ledger`,
      `/wallets/${id}/reconciliation`,
      `/wagering/transactions/${id}`,
    ]) {
      const result = await request(path, {
        method: path.endsWith('reconciliation') ? 'POST' : 'GET',
      });
      expect(result.status).toBe(404);
    }
    expect((await request('/wallets/not-a-uuid')).status).toBe(400);
  });
});

async function execute(em: EntityManager, sql: string, params: unknown[]) {
  const tx = em.getTransactionContext();
  if (!tx) throw new Error('Cleanup transaction missing');
  await em.getConnection().execute(sql, params, 'run', tx);
}
