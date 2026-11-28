import { describe, expect, it } from 'bun:test';

import { resolveQueueUrlForCleanup } from './localstack-sqs';

describe('temporary FIFO queue cleanup', () => {
  it('recovers the queue URL by its known name when creation returned no URL', async () => {
    const queueName = 'it-outbox-response-lost.fifo';
    const expectedUrl = `http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/${queueName}`;
    let requestedQueueName: string | undefined;

    const queueUrl = await resolveQueueUrlForCleanup(
      queueName,
      undefined,
      async (name) => {
        requestedQueueName = name;
        return expectedUrl;
      },
    );

    expect(requestedQueueName).toBe(queueName);
    expect(queueUrl).toBe(expectedUrl);
  });
});
