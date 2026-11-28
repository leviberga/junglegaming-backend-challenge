import { Injectable, ServiceUnavailableException } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';
import { ConfigService } from '@nestjs/config';
import { GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';

@Injectable()
export class HealthService {
  constructor(
    private readonly em: EntityManager,
    private readonly sqs: SQSClient,
    private readonly config: ConfigService,
  ) {}

  live() {
    return {
      status: 'ok',
    };
  }

  async database() {
    const result = await this.em.getConnection().execute('SELECT 1 AS result');
    return {
      database: result[0].result === 1 ? 'connected' : 'error',
    };
  }

  async ready() {
    const queueUrl = this.config
      .get<string>('SQS_TRANSACTIONS_QUEUE_URL')
      ?.trim();
    const [database, sqs] = await Promise.allSettled([
      withTimeout(this.em.getConnection().execute('SELECT 1'), 3000),
      queueUrl
        ? this.sqs.send(
            new GetQueueAttributesCommand({
              QueueUrl: queueUrl,
              AttributeNames: ['QueueArn'],
            }),
            { abortSignal: AbortSignal.timeout(3000) },
          )
        : Promise.reject(new Error('SQS queue is not configured')),
    ]);
    const checks = {
      database: database.status === 'fulfilled' ? 'up' : 'down',
      sqs: sqs.status === 'fulfilled' ? 'up' : 'down',
    };
    if (database.status === 'rejected' || sqs.status === 'rejected') {
      throw new ServiceUnavailableException({ status: 'not_ready', checks });
    }

    async function withTimeout<T>(
      operation: Promise<T>,
      timeoutMs: number,
    ): Promise<T> {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([
          operation,
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('Database health check timed out')),
              timeoutMs,
            );
          }),
        ]);
      } finally {
        if (timer) clearTimeout(timer);
      }
    }
    return { status: 'ready', checks };
  }
}
