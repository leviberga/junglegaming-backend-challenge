import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

import type { OutboxWorkerRunResult } from '../../../src/application/workers/outbox/outbox-publisher-worker';

const IPC_PREFIX = 'OUTBOX_PROCESS_IPC ';
const CHILD_TIMEOUT_MS = 30_000;

export type OutboxWorkerProcessMessage =
  | {
      kind: 'ready';
      processId: number;
      postgresPid: number;
    }
  | {
      kind: 'claimed';
      eventIds: string[];
      leaseTokens: Array<string | undefined>;
    }
  | {
      kind: 'completed';
      result: OutboxWorkerRunResult;
    }
  | {
      kind: 'fatal';
      error: string;
    };

type MessageKind = OutboxWorkerProcessMessage['kind'];
type MessageOf<K extends MessageKind> = Extract<
  OutboxWorkerProcessMessage,
  { kind: K }
>;

interface MessageWaiter {
  kind: MessageKind;
  resolve(message: OutboxWorkerProcessMessage): void;
  reject(error: Error): void;
  timeout: ReturnType<typeof setTimeout>;
}

interface ChildExit {
  code: number | null;
  signal: NodeJS.Signals | null;
}

export class OutboxWorkerProcess {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly bufferedMessages: OutboxWorkerProcessMessage[] = [];
  private readonly waiters: MessageWaiter[] = [];
  private readonly exitPromise: Promise<ChildExit>;
  private stderr = '';
  private exitResult?: ChildExit;

  constructor(queueUrl: string, batchSize = 1) {
    const scriptPath = fileURLToPath(
      new URL('../fixtures/outbox-worker-child.ts', import.meta.url),
    );
    this.child = spawn(process.execPath, ['run', scriptPath], {
      env: {
        ...process.env,
        OUTBOX_TEST_BATCH_SIZE: String(batchSize),
        SQS_EVENTS_QUEUE_URL: queueUrl,
      },
      stdio: ['pipe', 'pipe', 'pipe'],
    });

    const lines = createInterface({ input: this.child.stdout });
    lines.on('line', (line) => this.handleLine(line));
    this.child.stderr.on('data', (chunk: Buffer) => {
      this.stderr = `${this.stderr}${chunk.toString()}`.slice(-20_000);
    });
    this.child.on('error', (error) => {
      this.rejectWaiters(error);
    });

    this.exitPromise = new Promise((resolve) => {
      this.child.once('exit', (code, signal) => {
        this.exitResult = { code, signal };
        this.rejectWaiters(
          new Error(
            `Outbox worker process exited before completing IPC (code=${code}, signal=${signal})${this.stderr}`,
          ),
        );
        resolve(this.exitResult);
      });
    });
  }

  get processId(): number | undefined {
    return this.child.pid;
  }

  waitForMessage<K extends MessageKind>(
    kind: K,
    timeoutMs = CHILD_TIMEOUT_MS,
  ): Promise<MessageOf<K>> {
    const bufferedIndex = this.bufferedMessages.findIndex(
      (message) => message.kind === kind || message.kind === 'fatal',
    );
    if (bufferedIndex >= 0) {
      const [message] = this.bufferedMessages.splice(bufferedIndex, 1);
      if (message.kind === 'fatal') {
        return Promise.reject(new Error(message.error));
      }

      return Promise.resolve(message as MessageOf<K>);
    }

    if (this.exitResult) {
      return Promise.reject(this.exitError());
    }

    return new Promise<MessageOf<K>>((resolve, reject) => {
      const timeout = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) {
          this.waiters.splice(index, 1);
        }
        reject(
          new Error(
            `Timed out waiting for ${kind} from child worker${this.stderr}`,
          ),
        );
      }, timeoutMs);
      const waiter: MessageWaiter = {
        kind,
        resolve: (message) => resolve(message as MessageOf<K>),
        reject,
        timeout,
      };
      this.waiters.push(waiter);
    });
  }

  sendCommand(command: 'run' | 'release'): void {
    if (this.child.stdin.destroyed) {
      throw new Error('Cannot send a command to a closed worker process');
    }

    this.child.stdin.write(`${command}\n`);
  }

  async waitForExit(timeoutMs = CHILD_TIMEOUT_MS): Promise<ChildExit> {
    if (this.exitResult) {
      return this.exitResult;
    }

    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        this.exitPromise,
        new Promise<ChildExit>((_resolve, reject) => {
          timeout = setTimeout(
            () =>
              reject(
                new Error(
                  `Timed out waiting for worker process exit${this.stderr}`,
                ),
              ),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timeout) {
        clearTimeout(timeout);
      }
    }
  }

  async terminate(): Promise<ChildExit> {
    if (!this.exitResult) {
      this.child.kill('SIGKILL');
    }

    return this.waitForExit();
  }

  private handleLine(line: string): void {
    if (!line.startsWith(IPC_PREFIX)) {
      return;
    }

    let message: unknown;
    try {
      message = JSON.parse(line.slice(IPC_PREFIX.length));
    } catch (error) {
      this.rejectWaiters(
        new Error('Child worker emitted malformed IPC JSON', { cause: error }),
      );
      return;
    }

    if (!isWorkerProcessMessage(message)) {
      this.rejectWaiters(
        new Error('Child worker emitted an invalid IPC event'),
      );
      return;
    }

    if (message.kind === 'fatal') {
      this.bufferedMessages.push(message);
      this.rejectWaiters(new Error(message.error));
      return;
    }

    const waiterIndex = this.waiters.findIndex(
      (waiter) => waiter.kind === message.kind,
    );
    if (waiterIndex < 0) {
      this.bufferedMessages.push(message);
      return;
    }

    const [waiter] = this.waiters.splice(waiterIndex, 1);
    clearTimeout(waiter.timeout);
    waiter.resolve(message);
  }

  private rejectWaiters(error: Error): void {
    for (const waiter of this.waiters.splice(0)) {
      clearTimeout(waiter.timeout);
      waiter.reject(error);
    }
  }

  private exitError(): Error {
    return new Error(`Outbox worker process exited unexpectedly${this.stderr}`);
  }
}

function isWorkerProcessMessage(
  value: unknown,
): value is OutboxWorkerProcessMessage {
  if (typeof value !== 'object' || value === null || !('kind' in value)) {
    return false;
  }

  switch (value.kind) {
    case 'ready':
      return (
        'processId' in value &&
        typeof value.processId === 'number' &&
        'postgresPid' in value &&
        typeof value.postgresPid === 'number'
      );
    case 'claimed':
      return (
        'eventIds' in value &&
        Array.isArray(value.eventIds) &&
        'leaseTokens' in value &&
        Array.isArray(value.leaseTokens)
      );
    case 'completed':
      return 'result' in value && typeof value.result === 'object';
    case 'fatal':
      return 'error' in value && typeof value.error === 'string';
    default:
      return false;
  }
}
