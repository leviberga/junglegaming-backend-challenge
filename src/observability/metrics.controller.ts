import {
  ConsoleLogger,
  Controller,
  Get,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { EntityManager } from '@mikro-orm/postgresql';
import { GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import { MetricsService } from './metrics.service';

@Controller('metrics')
export class MetricsController {
  private readonly logger = new ConsoleLogger({
    context: MetricsController.name,
    json: true,
  });
  constructor(
    private readonly metrics: MetricsService,
    private readonly em: EntityManager,
    private readonly sqs: SQSClient,
    private readonly config: ConfigService,
  ) {}

  @Get()
  async getMetrics() {
    const queueUrl = this.config
      .get<string>('SQS_TRANSACTIONS_DLQ_URL')
      ?.trim();
    if (!queueUrl)
      throw new ServiceUnavailableException('DLQ is not configured');
    try {
      const [rows, queue] = await Promise.all([
        this.em.getConnection().execute(
          `SELECT COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at))), 0)::float8 AS lag_seconds
           FROM outbox_messages WHERE published_at IS NULL`,
        ) as Promise<Array<{ lag_seconds: number }>>,
        this.sqs.send(
          new GetQueueAttributesCommand({
            QueueUrl: queueUrl,
            AttributeNames: [
              'ApproximateNumberOfMessages',
              'ApproximateNumberOfMessagesNotVisible',
              'ApproximateNumberOfMessagesDelayed',
            ],
          }),
          { abortSignal: AbortSignal.timeout(3000) },
        ),
      ]);
      const attributes = queue.Attributes;
      if (
        !attributes ||
        attributes.ApproximateNumberOfMessages === undefined ||
        attributes.ApproximateNumberOfMessagesNotVisible === undefined ||
        attributes.ApproximateNumberOfMessagesDelayed === undefined
      ) {
        throw new Error('DLQ attributes are missing');
      }
      const dlqMessages =
        Number(attributes.ApproximateNumberOfMessages) +
        Number(attributes.ApproximateNumberOfMessagesNotVisible) +
        Number(attributes.ApproximateNumberOfMessagesDelayed);
      if (!Number.isSafeInteger(dlqMessages) || dlqMessages < 0)
        throw new Error('Invalid DLQ attributes');
      return {
        ...this.metrics.snapshot(),
        outboxLagSeconds: Math.max(0, rows[0].lag_seconds),
        dlqMessages,
      };
    } catch (error) {
      this.logger.error({
        event: 'metrics.collection.failed',
        errorType: error instanceof Error ? error.name : 'unknown',
      });
      throw new ServiceUnavailableException('Metrics dependencies unavailable');
    }
  }
}
