# Distributed Wagering Processor

## Project Overview

A NestJS backend for processing wagering transactions against player wallets.
It is designed to preserve financial consistency when requests race, messages
are delivered more than once, or a process stops between a database commit and
message acknowledgement.

## Key Features

- Processes `BET`, `WIN`, `LOSS`, `REFUND`, and `ROLLBACK` transactions.
  Positive wallet openings create an internal `OPENING` transaction.
- Maintains wallet balances and a financial ledger using decimal arithmetic and
  PostgreSQL `NUMERIC(19,2)`.
- Protects transaction identities and idempotency keys per provider; replays
  return the original persisted result without applying the movement again.
- Persists financial changes and Outbox events in the same PostgreSQL
  transaction. Wallet row locks serialize concurrent changes to the same wallet.
- Uses a transactional Inbox for SQS consumption and an Outbox publisher for
  integration events, with retries and a dead-letter queue for the input queue.
- Persists missing references as `PENDING_REFERENCE` and recovers them through a
  scheduled worker, including a terminal timeout.
- Protects the ledger against ordinary updates, deletes, and truncation with
  PostgreSQL triggers and privilege revocation.
- Reconstructs wallet balances from ledger entries without modifying them.
- Provides REST endpoints, health checks, JSON metrics, and structured logs.

## Architecture

The domain contains wallet, money, ledger, and transaction rules. Application
use cases coordinate those rules through repository and transaction interfaces.
Infrastructure implements PostgreSQL persistence, SQS messaging, and workers;
NestJS controllers expose the HTTP API.

The Inbox, financial writes, and Outbox events participate in database
transactions; the SQS acknowledgement and event publication occur outside
those transactions. Event delivery is therefore **at least once**, and
downstream consumers must deduplicate events by `eventId`.

See [Architecture](docs/ARCHITECTURE.md) for the detailed design, transaction
boundaries, recovery procedures, and trade-offs.

## Technology Stack

| Component            | Technology                                                             |
| -------------------- | ---------------------------------------------------------------------- |
| Application          | TypeScript, NestJS 12, Express                                         |
| Runtime and tests    | Bun 1.x, Bun Test; Node.js for the Nest CLI and production entry point |
| Persistence          | PostgreSQL 17, MikroORM 7                                              |
| Messaging            | Amazon SQS FIFO, AWS SDK for JavaScript v3                             |
| Local infrastructure | Docker Compose, LocalStack 4.12                                        |
| Decimal arithmetic   | decimal.js                                                             |
| Tooling              | TypeScript, Oxlint, Prettier                                           |

Dependency versions are specified in [package.json](package.json) and
[bun.lock](bun.lock); infrastructure image versions are in
[docker-compose.yml](docker-compose.yml).

## Prerequisites

- Bun 1.x with package installation support.
- Node.js 22.17 or newer, as required by the installed MikroORM packages.
- Docker and Docker Compose v2.
- Available local ports for PostgreSQL, LocalStack, and the HTTP server
  (defaults: `5432`, `4566`, and `3000`).

## Getting Started

From the repository root:

1. Install the dependencies:

   ```sh
   bun install --frozen-lockfile
   ```

2. Create `.env` from [.env.example](.env.example) **only if `.env` does not
   already exist**, and adjust local settings if necessary:

   ```sh
   test -e .env || cp .env.example .env
   ```

   In PowerShell, use
   `if (-not (Test-Path .env)) { Copy-Item .env.example .env }` instead.

3. Start the infrastructure and wait for its health checks:

   ```sh
   docker compose up -d --wait
   ```

   Compose runs PostgreSQL and LocalStack; the application runs on the host.
   The LocalStack initialization script creates the FIFO input, DLQ, and event
   queues.

4. Start the application:

   ```sh
   bun run start
   ```

   This command applies pending migrations to `DB_NAME` before starting NestJS;
   the application does not start if migration fails. To apply migrations
   separately, run `bun run migration:up`. The migration CLI requires the
   development dependencies. Coordinate migrations before starting multiple
   instances.

5. Check the service:

   ```sh
   curl http://localhost:3000/health/live
   curl http://localhost:3000/health/ready
   curl http://localhost:3000/metrics
   ```

For watch mode use `bun run start:dev`. For the production entry point, run
`bun run build` followed by `bun run start:prod`; the latter also applies
migrations first.

## Environment Configuration

[.env.example](.env.example) lists the local configuration:

- `POSTGRES_*` configures the Compose container; `DB_HOST`, `DB_PORT`,
  `DB_NAME`, `DB_USER`, and `DB_PASSWORD` configure the application's database
  connection. The migration role needs schema-change privileges.
- `AWS_DEFAULT_REGION` (or `AWS_REGION`), `SQS_ENDPOINT_URL`, and the AWS
  credential variables configure LocalStack access. The example credentials
  are local test values only; use the AWS SDK credential chain for AWS.
- `SQS_TRANSACTIONS_QUEUE_URL`, `SQS_TRANSACTIONS_DLQ_URL`, and
  `SQS_EVENTS_QUEUE_URL` identify the input, dead-letter, and event queues.
- The example enables `SQS_CONSUMER_ENABLED`, `OUTBOX_WORKER_ENABLED`, and
  `PENDING_REFERENCE_WORKER_ENABLED`; polling, retry, lease, and shutdown
  settings are listed alongside them.
- `INTEGRATION_DB_NAME` is a separate integration-test database, not the
  application database. `PORT` is optional and defaults to `3000`.

Do not commit `.env` or use the example passwords and LocalStack credentials
outside local development. The example PostgreSQL user is privileged; see
[Design Decisions and Limitations](#design-decisions-and-limitations).

## API Overview

All monetary amounts in HTTP requests and responses are decimal strings with
exactly two fractional digits, for example
`{"amount":"25.00","currency":"BRL"}`. Input currencies must be uppercase
ISO-4217 codes supported by the runtime. Wallet and player IDs are UUIDs.

| Method and path                                                           | Purpose                                                                                                                                  |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /wallets`                                                           | Open a wallet with `playerId` and `initialBalance`. A positive balance creates an atomic `OPENING` credit.                               |
| `GET /wallets/:walletId`                                                  | Read a wallet and its balance.                                                                                                           |
| `GET /wallets/:walletId/ledger`                                           | Read ledger entries; accepts opaque `cursor` and `limit` (default 50, maximum 100). Returns `items` and `nextCursor`.                    |
| `POST /wallets/:walletId/reconciliation`                                  | Compare the stored balance with the ledger-derived balance without changing either.                                                      |
| `POST /wagering/transactions`                                             | Submit a transaction. Requires exactly one nonempty `Idempotency-Key` header, without surrounding whitespace and at most 255 characters. |
| `GET /wagering/transactions/:transactionId`                               | Read a transaction by internal UUID.                                                                                                     |
| `GET /providers/:providerId/wagering/transactions/:externalTransactionId` | Read a transaction by provider and external ID.                                                                                          |
| `GET /health/live`                                                        | Check that the process is alive.                                                                                                         |
| `GET /health/ready`                                                       | Check PostgreSQL and the configured SQS input queue.                                                                                     |
| `GET /health/database`                                                    | Check the database connection.                                                                                                           |
| `GET /metrics`                                                            | Read JSON metrics.                                                                                                                       |
| `GET /`                                                                   | Return the NestJS sample greeting.                                                                                                       |

Example wallet creation:

```sh
curl -X POST http://localhost:3000/wallets \
  -H 'Content-Type: application/json' \
  -d '{"playerId":"550e8400-e29b-41d4-a716-446655440000","initialBalance":{"amount":"100.00","currency":"BRL"}}'
```

Use the returned wallet `id` and the same `playerId` for a wager:

```sh
curl -X POST http://localhost:3000/wagering/transactions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-bet-1' \
  -d '{"providerId":"example-provider","externalTransactionId":"bet-1","walletId":"REPLACE_WITH_WALLET_ID","playerId":"550e8400-e29b-41d4-a716-446655440000","roundId":"round-1","gameId":"game-1","kind":"BET","money":{"amount":"25.00","currency":"BRL"}}'
```

Use new player and transaction identifiers for independent examples.

`REFUND` and `ROLLBACK` require `referenceExternalTransactionId`; `WIN` may
include one. A submitted transaction returns `200` when processed, `202` when
pending, and `422` for a persisted business rejection. Replays use the status of
the persisted result. Conflicting identities return `409`; invalid input returns
`400`, missing resources `404`, and recognized transient infrastructure failures
`503`.

`X-Correlation-Id` is optional. When it is absent or invalid, the application
generates a correlation ID.

## Testing

```sh
# Unit tests, including the tests beside application source
bun test test/unit src

# PostgreSQL + LocalStack integration tests, with preflight and migrations
bun run test:integration

# Complete suite; when integration is configured, prepare it with the command above first
bun test

# Production build, type checking, and lint
bun run build
bunx tsc --noEmit
bun run lint
```

The integration preflight requires local PostgreSQL and LocalStack, creates
`INTEGRATION_DB_NAME` if necessary, and applies migrations to that database.
Its name must end in `_test` and differ from both `DB_NAME` and `POSTGRES_DB`.
Integration tests may be skipped by `bun test` when no integration configuration
is present; a partial configuration fails rather than silently skipping.

Tests cover financial rules and rollback, concurrent wagers and idempotency,
ledger integrity and reconstruction, Inbox/Outbox and SQS recovery, and HTTP
contracts. Some integration tests use separate processes and real PostgreSQL
and LocalStack services.

## Observability

`/health/live` is independent of external dependencies. `/health/ready` checks
PostgreSQL and the input SQS queue and returns `503` when either is unavailable;
worker backlog does not determine readiness.

`/metrics` returns JSON with transaction status counts, duplicates, retries,
lock conflicts, reconciliation divergences, processing duration/count, Outbox
lag, and approximate DLQ depth. Counters are process-local and reset on restart;
the database and SQS gauges are queried on demand. The endpoint returns `503`
if those gauges cannot be collected.

HTTP, consumer, publisher, and worker flows use structured JSON logs with
available correlation and entity identifiers, without logging full financial
payloads.

## Project Documentation

- [Architecture and design decisions](docs/ARCHITECTURE.md)
- [Original challenge requirements](docs/CHALLENGE.md)

## Design Decisions and Limitations

- There is no authentication or authorization. The API and provider-scoped
  queries must not be exposed as a security boundary.
- FIFO deduplication is time-limited, and Outbox delivery can be duplicated;
  downstream consumers need persistent deduplication. No global or per-aggregate
  publication order is guaranteed across publishers.
- The local Compose PostgreSQL role is a superuser and owns the tables. Ledger
  triggers block ordinary DML, but an owner or superuser can disable the
  protection. A less-privileged application role and an audited administrative
  maintenance process are needed outside this local setup.
- Reconciliation reports discrepancies; it does not repair balances or create
  compensating ledger entries. Metrics are not persisted or aggregated across
  instances.
- A pending reference relies on its persisted context and original Outbox event;
  external retention policies must preserve that event until resolution.
