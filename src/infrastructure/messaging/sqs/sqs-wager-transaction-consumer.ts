import {
  BeforeApplicationShutdown,
  ConsoleLogger,
  Injectable,
  OnModuleInit,
  Optional,
  Inject,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { randomUUID } from 'node:crypto';
import { EntityManager } from '@mikro-orm/postgresql';
import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';

import { DomainError } from '../../../domain/shared/errors/domain.error';
import { WalletNotFoundError } from '../../../application/errors/wallet-not-found.error';
import { WagerTransactionStatus } from '../../../domain/wager-transaction/wager-transaction-status';
import { createEventContext } from '../../../application/events/create-event-context';
import { ProcessWagerTransactionUseCase } from '../../../application/use-cases/wager-transaction/process-wager-transaction/process-wager-transaction.use-case';
import { MikroOrmTransactionManager } from '../../persistence/mikro-orm/mikro-orm-transaction-manager';
import { MikroOrmInboxRepository } from '../../persistence/mikro-orm/repositories/mikro-orm-inbox.repository';
import { MikroOrmOutboxRepository } from '../../persistence/mikro-orm/repositories/mikro-orm-outbox.repository';
import { MikroOrmWalletRepository } from '../../persistence/mikro-orm/repositories/mikro-orm-wallet.repository';
import { MikroOrmWalletLedgerRepository } from '../../persistence/mikro-orm/repositories/mikro-orm-wallet-ledger.repository';
import { MikroOrmWagerTransactionRepository } from '../../persistence/mikro-orm/repositories/mikro-orm-wager-transaction.repository';
import {
  MalformedWagerTransactionMessageError,
  parseWagerTransactionSqsBody,
} from './wager-transaction-sqs-message';
import { MetricsService } from '../../../observability/metrics.service';

export interface SqsWagerTransactionConsumerOptions {
  enabled: boolean;
  queueUrl: string;
  visibilityTimeoutSeconds: number;
  maxBatchSize: number;
  pollIntervalMs: number;
  shutdownTimeoutMs: number;
  leaseDurationMs: number;
  transientRetryBaseMs: number;
  transientRetryMaxMs: number;
}

type MessageAction =
  | {
      kind: 'ack';
      result?: {
        transactionId: string;
        status: WagerTransactionStatus;
        idempotentReplay: boolean;
      };
    }
  | { kind: 'duplicate' }
  | { kind: 'business'; error: string }
  | { kind: 'transient'; delaySeconds: number; error: string }
  | { kind: 'permanent'; error: string };

class UncertainCommitError extends Error {
  constructor(cause: unknown) {
    super('Inbox transaction commit outcome is uncertain', { cause });
  }
}

@Injectable()
export class SqsWagerTransactionConsumer
  implements OnModuleInit, BeforeApplicationShutdown
{
  private readonly logger = new ConsoleLogger({
    context: SqsWagerTransactionConsumer.name,
    json: true,
  });
  private stopping = false;
  private readonly shutdownController = new AbortController();
  private pollTimer?: ReturnType<typeof setTimeout>;
  private activeCycle?: Promise<number>;

  constructor(
    private readonly sqsClient: SQSClient,
    @Optional()
    @Inject(EntityManager)
    private readonly em: EntityManager | undefined,
    private readonly configService: ConfigService,
    @Optional() private readonly metrics?: MetricsService,
  ) {}

  onModuleInit(): void {
    if (this.stopping) return;
    const options = resolveSqsWagerTransactionConsumerOptions(
      this.configService,
    );
    if (!options.enabled) {
      this.logger.debug({ event: 'wager-consumer.disabled' });
      return;
    }

    this.logger.log({
      event: 'wager-consumer.started',
      queueUrl: options.queueUrl,
      visibilityTimeoutSeconds: options.visibilityTimeoutSeconds,
      batchSize: options.maxBatchSize,
    });
    void this.pollLoop(options);
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopping = true;
    this.shutdownController.abort();
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = undefined;
    }

    const options = resolveSqsWagerTransactionConsumerOptions(
      this.configService,
    );
    if (this.activeCycle) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const completed = await Promise.race([
        this.activeCycle.then(
          () => true,
          () => true,
        ),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), options.shutdownTimeoutMs);
        }),
      ]);
      if (timer) clearTimeout(timer);
      if (!completed) {
        this.logger.error({
          event: 'wager-consumer.shutdown_timeout',
          shutdownTimeoutMs: options.shutdownTimeoutMs,
        });
        process.exit(1);
      }
    }

    this.logger.log({ event: 'wager-consumer.stopped' });
  }

  runOnce(
    options = resolveSqsWagerTransactionConsumerOptions(this.configService),
  ): Promise<number> {
    if (this.stopping) {
      return Promise.resolve(0);
    }
    if (!options.enabled || !options.queueUrl) {
      return Promise.reject(new Error('SQS wager consumer is disabled'));
    }
    if (this.activeCycle) return this.activeCycle;
    const cycle = this.receiveAndProcess(options);
    this.activeCycle = cycle;
    void cycle.then(
      () => {
        if (this.activeCycle === cycle) this.activeCycle = undefined;
      },
      () => {
        if (this.activeCycle === cycle) this.activeCycle = undefined;
      },
    );
    return cycle;
  }

  private async receiveAndProcess(
    options: SqsWagerTransactionConsumerOptions,
  ): Promise<number> {
    const active: Promise<void>[] = [];
    let received = 0;
    try {
      while (received < options.maxBatchSize && !this.stopping) {
        const signal = AbortSignal.any([
          this.shutdownController.signal,
          AbortSignal.timeout(options.shutdownTimeoutMs),
        ]);
        let response;
        try {
          response = await this.sqsClient.send(
            new ReceiveMessageCommand({
              QueueUrl: options.queueUrl,
              MaxNumberOfMessages: 1,
              WaitTimeSeconds: received === 0 ? 20 : 0,
              VisibilityTimeout: options.visibilityTimeoutSeconds,
              MessageSystemAttributeNames: [
                'ApproximateReceiveCount',
                'MessageGroupId',
              ],
            }),
            { abortSignal: signal },
          );
        } catch (error) {
          if (
            this.stopping &&
            this.shutdownController.signal.aborted &&
            signal.reason === this.shutdownController.signal.reason &&
            error instanceof Error &&
            error.name === 'AbortError'
          ) {
            break;
          }
          throw error;
        }
        const message = response.Messages?.[0];
        if (!message) break;
        received++;
        if (!message.ReceiptHandle) {
          this.logger.error({ event: 'wager-consumer.missing_receipt_handle' });
          continue;
        }
        const startedAt = performance.now();
        const processing = this.processMessage(
          options.queueUrl,
          message.ReceiptHandle,
          message.Body,
          options,
          Number(message.Attributes?.ApproximateReceiveCount) || 1,
        )
          .then(
            () => undefined,
            (error: unknown) => {
              this.logger.error({
                event: 'wager-consumer.message_failed',
                errorType: error instanceof Error ? error.name : 'unknown',
              });
            },
          )
          .finally(() => this.metrics?.duration(performance.now() - startedAt));
        active.push(processing);
      }
    } finally {
      await Promise.all(active);
    }
    return received;
  }

  private async pollLoop(
    options: SqsWagerTransactionConsumerOptions,
  ): Promise<void> {
    if (this.stopping) {
      return;
    }
    try {
      await this.runOnce(options);
    } catch (error) {
      this.logger.error({
        event: 'wager-consumer.poll_failed',
        errorType: error instanceof Error ? error.name : 'unknown',
      });
    } finally {
      if (!this.stopping) {
        this.pollTimer = setTimeout(
          () => void this.pollLoop(options),
          options.pollIntervalMs,
        );
      }
    }
  }

  private async processMessage(
    queueUrl: string,
    receiptHandle: string,
    body: string | undefined,
    options: SqsWagerTransactionConsumerOptions,
    receiveCount: number,
  ): Promise<void> {
    let action: MessageAction;
    let parsedMessage:
      ReturnType<typeof parseWagerTransactionSqsBody> | undefined;

    if (body === undefined) {
      action = {
        kind: 'permanent',
        error: 'SQS message body is missing',
      };
    } else {
      try {
        const parsed = parseWagerTransactionSqsBody(body);
        parsedMessage = parsed;
        try {
          action = await this.processEnvelope(parsed, options, receiveCount);
        } catch (error) {
          if (error instanceof UncertainCommitError) {
            try {
              action = await this.confirmUncertainCommit(parsed, options);
            } catch (confirmationError) {
              this.logger.error({
                event: 'wager-consumer.commit_confirmation_failed',
                correlationId: parsed.envelope.messageId,
                messageId: parsed.envelope.messageId,
                walletId: parsed.command.walletId,
                providerId: parsed.command.providerId,
                errorType:
                  confirmationError instanceof Error
                    ? confirmationError.name
                    : 'unknown',
              });
              action = {
                kind: 'transient',
                delaySeconds: retryDelaySeconds(options, receiveCount),
                error: error.message,
              };
            }
          } else {
            this.metrics?.error(error);
            action = classifyError(
              error,
              retryDelaySeconds(options, receiveCount),
            );
            if (action.kind === 'transient' || action.kind === 'business') {
              const failure = action;
              try {
                action = await this.persistFailure(parsed, options, failure);
              } catch (retryError) {
                this.logger.error({
                  event: 'wager-consumer.retry_persistence_failed',
                  correlationId: parsed.envelope.messageId,
                  messageId: parsed.envelope.messageId,
                  walletId: parsed.command.walletId,
                  providerId: parsed.command.providerId,
                  errorType:
                    retryError instanceof Error ? retryError.name : 'unknown',
                });
                action = {
                  kind: 'transient',
                  delaySeconds: retryDelaySeconds(options, receiveCount),
                  error: `Could not persist processing outcome: ${failure.error}`,
                };
              }
            }
          }
        }
      } catch (error) {
        action =
          error instanceof MalformedWagerTransactionMessageError
            ? { kind: 'permanent', error: error.message }
            : classifyError(error, retryDelaySeconds(options, receiveCount));
      }
    }

    const logContext = parsedMessage
      ? {
          correlationId: parsedMessage.envelope.messageId,
          messageId: parsedMessage.envelope.messageId,
          walletId: parsedMessage.command.walletId,
          providerId: parsedMessage.command.providerId,
        }
      : {};
    if (action.kind === 'ack' && action.result) {
      this.metrics?.transaction(
        action.result.status,
        action.result.idempotentReplay,
      );
    } else if (action.kind === 'duplicate') {
      this.metrics?.duplicate();
    }

    if (action.kind === 'ack' || action.kind === 'duplicate') {
      await this.sqsClient.send(
        new DeleteMessageCommand({
          QueueUrl: queueUrl,
          ReceiptHandle: receiptHandle,
        }),
        { abortSignal: AbortSignal.timeout(options.shutdownTimeoutMs) },
      );
      this.logger.log({
        event:
          action.kind === 'duplicate'
            ? 'wager-consumer.duplicate_acked'
            : 'wager-consumer.message_acked',
        ...logContext,
        ...(action.kind === 'ack' && action.result
          ? {
              transactionId: action.result.transactionId,
              status: action.result.status,
            }
          : {}),
      });
      return;
    }

    if (action.kind === 'permanent') {
      this.logger.warn({
        event: 'wager-consumer.permanent_error',
        ...logContext,
        reason:
          action.error === 'Inbox payload conflict'
            ? 'INBOX_PAYLOAD_CONFLICT'
            : 'PERMANENT_MESSAGE_ERROR',
      });
      return;
    }
    if (action.kind === 'transient') {
      this.metrics?.retry();
      await this.sqsClient
        .send(
          new ChangeMessageVisibilityCommand({
            QueueUrl: queueUrl,
            ReceiptHandle: receiptHandle,
            VisibilityTimeout: action.delaySeconds,
          }),
          { abortSignal: AbortSignal.timeout(options.shutdownTimeoutMs) },
        )
        .catch((error) => {
          this.logger.error({
            event: 'wager-consumer.visibility_change_failed',
            ...logContext,
            errorType: error instanceof Error ? error.name : 'unknown',
          });
        });
      this.logger.warn({
        event: 'wager-consumer.transient_retry',
        ...logContext,
        visibilityTimeoutSeconds: action.delaySeconds,
      });
      return;
    }
    throw new Error('Business rejection was not persisted');
  }

  private async confirmUncertainCommit(
    parsed: ReturnType<typeof parseWagerTransactionSqsBody>,
    options: SqsWagerTransactionConsumerOptions,
  ): Promise<MessageAction> {
    if (!this.em) throw new Error('EntityManager is required to confirm Inbox');
    return this.em.fork({ clear: true }).transactional(async (em) => {
      const message = await new MikroOrmInboxRepository(
        em,
      ).findByConsumerAndMessageId(
        SqsWagerTransactionConsumer.name,
        parsed.envelope.messageId,
      );
      if (message && message.payloadHash !== parsed.payloadHash) {
        return { kind: 'permanent', error: 'Inbox payload conflict' };
      }
      if (message?.status === 'processed') {
        await this.validateProcessedDuplicate(em, parsed);
        return { kind: 'duplicate' };
      }
      return {
        kind: 'transient',
        delaySeconds: retryDelaySeconds(options, 1),
        error: 'Inbox transaction commit was not confirmed',
      };
    });
  }

  private async persistFailure(
    parsed: ReturnType<typeof parseWagerTransactionSqsBody>,
    options: SqsWagerTransactionConsumerOptions,
    action: Extract<MessageAction, { kind: 'transient' | 'business' }>,
  ): Promise<MessageAction> {
    if (!this.em)
      throw new Error('EntityManager is required to persist Inbox retry');
    return this.em.fork({ clear: true }).transactional(
      async (transactionalEm) => {
        const inbox = new MikroOrmInboxRepository(transactionalEm);
        const token = randomUUID();
        const claim = await inbox.claimProcessing(
          SqsWagerTransactionConsumer.name,
          parsed.envelope.messageId,
          parsed.payloadHash,
          parsed.payload,
          token,
          options.leaseDurationMs,
        );
        if (claim.kind === 'processed') {
          await this.validateProcessedDuplicate(transactionalEm, parsed);
          return { kind: 'duplicate' };
        }
        if (claim.kind === 'conflict')
          return { kind: 'permanent', error: 'Inbox payload conflict' };
        if (claim.kind === 'deferred')
          return {
            kind: 'transient',
            error: action.error,
            delaySeconds: claim.delaySeconds,
          };
        if (claim.kind === 'processing')
          return {
            kind: 'transient',
            error: action.error,
            delaySeconds: Math.max(
              1,
              Math.ceil(options.leaseDurationMs / 1000),
            ),
          };
        if (action.kind === 'business') {
          const marked = await inbox.markProcessed(
            SqsWagerTransactionConsumer.name,
            parsed.envelope.messageId,
            token,
          );
          if (!marked)
            throw new Error('Inbox processing confirmation was stale');
          this.logger.warn({
            event: 'wager-consumer.business_rejection',
            correlationId: parsed.envelope.messageId,
            messageId: parsed.envelope.messageId,
            walletId: parsed.command.walletId,
            providerId: parsed.command.providerId,
          });
          return { kind: 'ack' };
        }
        const scheduled = await inbox.scheduleRetry(
          SqsWagerTransactionConsumer.name,
          parsed.envelope.messageId,
          token,
          action.delaySeconds,
          action.error,
        );
        if (!scheduled) throw new Error('Inbox retry scheduling was stale');
        return action;
      },
      { clear: true },
    );
  }

  private async processEnvelope(
    parsed: ReturnType<typeof parseWagerTransactionSqsBody>,
    options: SqsWagerTransactionConsumerOptions,
    receiveCount: number,
  ): Promise<MessageAction> {
    if (!this.em) {
      throw new Error(
        'EntityManager is required to process wager transaction messages',
      );
    }
    const fork = this.em.fork({ clear: true });
    let operationFinished = false;
    try {
      return await fork.transactional(
        async (transactionalEm) => {
          const action = await (async (): Promise<MessageAction> => {
            const inboxRepository = new MikroOrmInboxRepository(
              transactionalEm,
            );
            const leaseToken = randomUUID();
            const claim = await inboxRepository.claimProcessing(
              SqsWagerTransactionConsumer.name,
              parsed.envelope.messageId,
              parsed.payloadHash,
              parsed.payload,
              leaseToken,
              options.leaseDurationMs,
            );

            if (claim.kind === 'conflict') {
              return {
                kind: 'permanent',
                error: 'Inbox payload conflict',
              } satisfies MessageAction;
            }
            if (claim.kind === 'processed') {
              try {
                await this.validateProcessedDuplicate(transactionalEm, parsed);
              } catch (error) {
                return {
                  kind: 'transient',
                  delaySeconds: retryDelaySeconds(options, receiveCount),
                  error: `Pending duplicate validation failed: ${error instanceof Error ? error.message : String(error)}`,
                };
              }
              return { kind: 'duplicate' } satisfies MessageAction;
            }
            if (claim.kind === 'processing') {
              return {
                kind: 'transient',
                delaySeconds: Math.max(
                  1,
                  Math.ceil(options.leaseDurationMs / 1000),
                ),
                error: 'Inbox message is already being processed',
              } satisfies MessageAction;
            }
            if (claim.kind === 'deferred') {
              return {
                kind: 'transient',
                delaySeconds: claim.delaySeconds,
                error: 'Inbox retry is not yet due',
              } satisfies MessageAction;
            }

            const result = await this.executeUseCase(
              transactionalEm,
              parsed.command,
              parsed.envelope.messageId,
            );

            let status = result.status;
            if (
              status === WagerTransactionStatus.PENDING_REFERENCE &&
              result.idempotentReplay
            ) {
              try {
                status = await this.validatePendingReplay(
                  transactionalEm,
                  result.transactionId,
                );
              } catch (error) {
                throw new Error(
                  `Pending replay validation failed: ${error instanceof Error ? error.message : String(error)}`,
                  { cause: error },
                );
              }
            }
            if (
              status === WagerTransactionStatus.PROCESSED ||
              status === WagerTransactionStatus.REJECTED ||
              status === WagerTransactionStatus.PENDING_REFERENCE
            ) {
              const marked = await inboxRepository.markProcessed(
                SqsWagerTransactionConsumer.name,
                parsed.envelope.messageId,
                leaseToken,
              );
              if (!marked) {
                throw new Error('Inbox processing confirmation was stale');
              }
              return {
                kind: 'ack',
                result: {
                  transactionId: result.transactionId,
                  status,
                  idempotentReplay: result.idempotentReplay,
                },
              } satisfies MessageAction;
            }

            const delaySeconds = retryDelaySeconds(options, receiveCount);
            const scheduled = await inboxRepository.scheduleRetry(
              SqsWagerTransactionConsumer.name,
              parsed.envelope.messageId,
              leaseToken,
              delaySeconds,
              `Transaction is waiting for processing or a reference: ${status}`,
            );
            if (!scheduled) throw new Error('Inbox retry scheduling was stale');

            return {
              kind: 'transient',
              delaySeconds,
              error: `Transaction status ${status}`,
            } satisfies MessageAction;
          })();
          operationFinished = true;
          return action;
        },
        { clear: true },
      );
    } catch (error) {
      if (operationFinished) throw new UncertainCommitError(error);
      throw error;
    }
  }

  private async validateProcessedDuplicate(
    em: EntityManager,
    parsed: ReturnType<typeof parseWagerTransactionSqsBody>,
  ): Promise<void> {
    const wager = await new MikroOrmWagerTransactionRepository(
      em,
    ).findByProviderIdAndExternalTransactionId(
      parsed.command.providerId,
      parsed.command.externalTransactionId,
    );
    if (wager?.status === WagerTransactionStatus.PENDING_REFERENCE) {
      await this.validatePendingReplay(em, wager.id);
    }
  }

  private async validatePendingReplay(
    em: EntityManager,
    transactionId: string,
  ): Promise<WagerTransactionStatus> {
    const transactions = new MikroOrmWagerTransactionRepository(em);
    const walletId = await transactions.findWalletIdById(transactionId);
    if (
      !walletId ||
      !(await new MikroOrmWalletRepository(em).findByIdForUpdate(walletId))
    ) {
      throw new Error(`Pending replay wallet missing for ${transactionId}`);
    }
    const wager = await transactions.findByIdForUpdate(transactionId);
    if (!wager || wager.walletId !== walletId) {
      throw new Error(
        `Pending replay transaction changed or disappeared: ${transactionId}`,
      );
    }
    if (wager.status !== WagerTransactionStatus.PENDING_REFERENCE) {
      return wager.status;
    }
    const tx = em.getTransactionContext();
    if (!tx)
      throw new Error('Pending replay validation requires a transaction');
    const jobs = (await em
      .getConnection()
      .execute(
        'SELECT transaction_id FROM wager_pending_reference_jobs WHERE transaction_id = ? FOR UPDATE',
        [transactionId],
        'all',
        tx,
      )) as Array<{ transaction_id: string }>;
    const context =
      await transactions.findPendingReferenceContext(transactionId);
    if (!jobs.length || !context) {
      throw new Error(
        `Pending replay job or context missing for ${transactionId}`,
      );
    }
    if (
      !(await transactions.hasConsistentPendingReferenceEvent(wager, context))
    ) {
      throw new Error(
        `Pending replay event or context inconsistent for ${transactionId}`,
      );
    }
    return wager.status;
  }

  private async executeUseCase(
    em: EntityManager,
    command: ReturnType<typeof parseWagerTransactionSqsBody>['command'],
    messageId: string,
  ) {
    const transactionManager = new MikroOrmTransactionManager(em);
    const useCase = new ProcessWagerTransactionUseCase(
      new MikroOrmWalletRepository(em),
      new MikroOrmWalletLedgerRepository(em),
      new MikroOrmWagerTransactionRepository(em),
      new MikroOrmOutboxRepository(em),
      transactionManager,
    );
    return useCase.execute(
      command,
      createEventContext({ correlationId: messageId }),
    );
  }
}

export function resolveSqsWagerTransactionConsumerOptions(
  configService: ConfigService,
): SqsWagerTransactionConsumerOptions {
  const enabled = readBoolean(configService, 'SQS_CONSUMER_ENABLED', false);
  const queueUrl = configService
    .get<string>('SQS_TRANSACTIONS_QUEUE_URL')
    ?.trim();
  if (enabled && !queueUrl) {
    throw new Error(
      'SQS_TRANSACTIONS_QUEUE_URL is required when SQS_CONSUMER_ENABLED is true',
    );
  }

  const options = {
    enabled,
    queueUrl: queueUrl ?? '',
    visibilityTimeoutSeconds: readPositiveInteger(
      configService,
      'SQS_CONSUMER_VISIBILITY_TIMEOUT_SECONDS',
      30,
      43_200,
    ),
    maxBatchSize: readPositiveInteger(
      configService,
      'SQS_CONSUMER_MAX_BATCH_SIZE',
      10,
      10,
    ),
    pollIntervalMs: readPositiveInteger(
      configService,
      'SQS_CONSUMER_POLL_INTERVAL_MS',
      1_000,
      2_147_483_647,
    ),
    shutdownTimeoutMs: readPositiveInteger(
      configService,
      'SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS',
      30_000,
      2_147_483_647,
    ),
    leaseDurationMs: readPositiveInteger(
      configService,
      'SQS_CONSUMER_LEASE_DURATION_MS',
      120_000,
      2_147_483_647,
    ),
    transientRetryBaseMs: readPositiveInteger(
      configService,
      'SQS_CONSUMER_RETRY_BASE_MS',
      1_000,
      43_200_000,
    ),
    transientRetryMaxMs: readPositiveInteger(
      configService,
      'SQS_CONSUMER_RETRY_MAX_MS',
      300_000,
      43_200_000,
    ),
  };
  if (options.transientRetryBaseMs > options.transientRetryMaxMs) {
    throw new Error(
      'SQS_CONSUMER_RETRY_BASE_MS cannot exceed SQS_CONSUMER_RETRY_MAX_MS',
    );
  }
  return options;
}

function retryDelaySeconds(
  options: SqsWagerTransactionConsumerOptions,
  receiveCount: number,
): number {
  const attempt =
    Number.isSafeInteger(receiveCount) && receiveCount > 0 ? receiveCount : 1;
  const delayMs = Math.min(
    options.transientRetryMaxMs,
    options.transientRetryBaseMs * 2 ** Math.min(attempt - 1, 53),
  );
  return Math.max(1, Math.ceil(delayMs / 1000));
}

function classifyError(error: unknown, delaySeconds: number): MessageAction {
  if (error instanceof WalletNotFoundError) {
    return { kind: 'business', error: `${error.code}: ${error.message}` };
  }
  if (error instanceof DomainError) {
    return {
      kind: 'permanent',
      error: `${error.code}: ${error.message}`,
    };
  }
  return {
    kind: 'transient',
    delaySeconds,
    error: error instanceof Error ? error.message : String(error),
  };
}

function readBoolean(
  configService: ConfigService,
  key: string,
  fallback: boolean,
): boolean {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }
  switch (value.trim().toLowerCase()) {
    case 'true':
      return true;
    case 'false':
      return false;
    default:
      throw new Error(`${key} must be "true" or "false"`);
  }
}

function readPositiveInteger(
  configService: ConfigService,
  key: string,
  fallback: number,
  maximum: number,
): number {
  const value = configService.get<string>(key);
  if (value === undefined) {
    return fallback;
  }
  const normalized = value.trim();
  if (!/^\d+$/.test(normalized)) {
    throw new Error(`${key} must be a positive integer`);
  }
  const parsed = Number(normalized);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > maximum) {
    throw new Error(`${key} must be between 1 and ${maximum}`);
  }
  return parsed;
}
