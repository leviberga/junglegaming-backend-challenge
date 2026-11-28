import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import { ConfigService } from '@nestjs/config';
import { createPendingReferenceWorkerOptions } from '../../src/application/workers/pending-reference/pending-reference-worker.options';
import { createOutboxWorkerOptions } from '../../src/infrastructure/messaging/outbox/outbox-worker.module';
import { resolveSqsWagerTransactionConsumerOptions } from '../../src/infrastructure/messaging/sqs/sqs-wager-transaction-consumer';

describe('delivered execution configuration', () => {
  it('enables all workers with valid options in .env.example', () => {
    const values: Record<string, string> = {};
    for (const line of readFileSync('.env.example', 'utf8').split(/\r?\n/)) {
      const match = /^([A-Z][A-Z0-9_]*)=(.*)$/.exec(line);
      if (match) values[match[1]] = match[2];
    }
    const config = new ConfigService(values);
    expect(createPendingReferenceWorkerOptions(config).enabled).toBe(true);
    expect(createOutboxWorkerOptions(config).enabled).toBe(true);
    expect(resolveSqsWagerTransactionConsumerOptions(config).enabled).toBe(
      true,
    );
  });

  it('runs migrations before each documented application start command', () => {
    const manifest = JSON.parse(readFileSync('package.json', 'utf8')) as {
      scripts: Record<string, string>;
    };
    for (const command of ['start', 'start:dev', 'start:debug', 'start:prod']) {
      expect(
        manifest.scripts[command].startsWith('bun run migration:up && '),
      ).toBe(true);
    }
  });
});
