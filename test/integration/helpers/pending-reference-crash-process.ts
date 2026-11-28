import { spawn } from 'node:child_process';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import type { PendingReferenceClaim } from '../../../src/application/ports/repositories/pending-reference-job.repository';

export async function crashPendingReferenceProcess(
  stage: 'claim' | 'before-commit' | 'after-commit',
): Promise<PendingReferenceClaim> {
  const script = resolve(
    'test',
    'integration',
    'fixtures',
    'pending-reference-worker-child.ts',
  );
  const child = spawn(process.execPath, ['run', script, stage], {
    env: process.env,
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (chunk: Buffer) => {
    stderr += chunk.toString();
  });
  const exited = new Promise<void>((resolve) =>
    child.once('exit', () => resolve()),
  );
  const lines = createInterface({ input: child.stdout });
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await new Promise<PendingReferenceClaim>((resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error(`Child did not reach ${stage}: ${stderr}`)),
        30000,
      );
      lines.on('line', (line) => {
        const prefix = 'PENDING_CRASH_READY ';
        if (!line.startsWith(prefix)) return;
        try {
          const value: unknown = JSON.parse(line.slice(prefix.length));
          if (
            typeof value !== 'object' ||
            value === null ||
            !('stage' in value) ||
            value.stage !== stage ||
            !('claim' in value) ||
            typeof value.claim !== 'object' ||
            value.claim === null ||
            !('transactionId' in value.claim) ||
            typeof value.claim.transactionId !== 'string' ||
            !('jobId' in value.claim) ||
            typeof value.claim.jobId !== 'string' ||
            !('revision' in value.claim) ||
            typeof value.claim.revision !== 'number'
          ) {
            reject(new Error('Invalid child process response'));
            return;
          }
          resolve({
            transactionId: value.claim.transactionId,
            jobId: value.claim.jobId,
            revision: value.claim.revision,
          });
        } catch (error) {
          reject(error);
        }
      });
      child.once('error', reject);
      child.once('exit', () =>
        reject(new Error(`Child exited early: ${stderr}`)),
      );
    });
  } finally {
    if (timer) clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null)
      child.kill('SIGKILL');
    await exited;
    lines.close();
  }
}
