import { beforeEach, describe, expect, it, mock } from 'bun:test';
import { Test } from '@nestjs/testing';
import { EntityManager } from '@mikro-orm/postgresql';
import { ConfigService } from '@nestjs/config';
import { SQSClient, GetQueueAttributesCommand } from '@aws-sdk/client-sqs';
import { ServiceUnavailableException } from '@nestjs/common';
import { HealthService } from './health.service';

describe('HealthService', () => {
  const execute = mock(async (): Promise<unknown[]> => [{ result: 1 }]);
  const send = mock(
    async (_command: GetQueueAttributesCommand): Promise<object> => ({}),
  );
  let service: HealthService;

  beforeEach(async () => {
    execute.mockReset();
    execute.mockResolvedValue([{ result: 1 }]);
    send.mockReset();
    send.mockResolvedValue({});
    const module = await Test.createTestingModule({
      providers: [
        HealthService,
        {
          provide: EntityManager,
          useValue: { getConnection: () => ({ execute }) },
        },
        { provide: SQSClient, useValue: { send } },
        {
          provide: ConfigService,
          useValue: new ConfigService({
            SQS_TRANSACTIONS_QUEUE_URL: 'http://localhost/queue.fifo',
          }),
        },
      ],
    }).compile();
    service = module.get(HealthService);
  });

  it('keeps liveness independent of dependencies', () => {
    expect(service.live()).toEqual({ status: 'ok' });
  });

  it('checks PostgreSQL and SQS for readiness', async () => {
    expect(await service.ready()).toEqual({
      status: 'ready',
      checks: { database: 'up', sqs: 'up' },
    });
    expect(execute).toHaveBeenCalledWith('SELECT 1');
    expect(send.mock.calls[0][0]).toBeInstanceOf(GetQueueAttributesCommand);
  });

  it('returns unavailable when PostgreSQL is down', async () => {
    execute.mockRejectedValue(new Error('database unavailable'));
    try {
      await service.ready();
      throw new Error('Expected readiness failure');
    } catch (error) {
      expect(error).toBeInstanceOf(ServiceUnavailableException);
      expect((error as ServiceUnavailableException).getResponse()).toEqual({
        status: 'not_ready',
        checks: { database: 'down', sqs: 'up' },
      });
    }
  });

  it('returns unavailable when SQS is down', async () => {
    send.mockRejectedValue(new Error('SQS unavailable'));
    try {
      await service.ready();
      throw new Error('Expected readiness failure');
    } catch (error) {
      expect(error).toBeInstanceOf(ServiceUnavailableException);
      expect((error as ServiceUnavailableException).getResponse()).toEqual({
        status: 'not_ready',
        checks: { database: 'up', sqs: 'down' },
      });
    }
  });
});
