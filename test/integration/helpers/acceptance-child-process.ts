import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { resolve } from 'node:path';
import { createInterface, type Interface } from 'node:readline';

export class AcceptanceChildProcess {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly lines: Interface;
  private readonly exited: Promise<void>;
  private readonly bufferedLines: string[] = [];
  private stderr = '';
  private processError?: Error;

  constructor(script: string, args: string[]) {
    this.child = spawn(
      process.execPath,
      ['run', resolve('test', 'integration', 'fixtures', script), ...args],
      { env: process.env, stdio: ['pipe', 'pipe', 'pipe'] },
    );
    this.lines = createInterface({ input: this.child.stdout });
    this.lines.on('line', (line) => this.bufferedLines.push(line));
    this.child.on('error', (error) => {
      this.processError = error;
    });
    this.child.stderr.on('data', (chunk: Buffer) => {
      this.stderr += chunk.toString();
    });
    this.exited = new Promise((resolveExit) => {
      this.child.once('exit', () => resolveExit());
    });
  }

  async waitFor(prefix: string): Promise<unknown> {
    return new Promise((resolveLine, reject) => {
      const readBufferedLine = () => {
        const index = this.bufferedLines.findIndex((line) =>
          line.startsWith(`${prefix} `),
        );
        if (index < 0) return false;
        const line = this.bufferedLines.splice(index, 1)[0]!;
        finish(() => {
          try {
            resolveLine(JSON.parse(line.slice(prefix.length + 1)) as unknown);
          } catch (error) {
            reject(error);
          }
        });
        return true;
      };
      const timer = setTimeout(
        () =>
          finish(() =>
            reject(
              new Error(`Timed out waiting for ${prefix}: ${this.stderr}`),
            ),
          ),
        30000,
      );
      const onLine = () => {
        readBufferedLine();
      };
      const onExit = () =>
        finish(() =>
          reject(new Error(`Child exited before ${prefix}: ${this.stderr}`)),
        );
      const onError = (error: Error) => finish(() => reject(error));
      const finish = (action: () => void) => {
        clearTimeout(timer);
        this.lines.off('line', onLine);
        this.child.off('exit', onExit);
        this.child.off('error', onError);
        action();
      };
      this.lines.on('line', onLine);
      this.child.once('exit', onExit);
      this.child.once('error', onError);
      if (readBufferedLine()) return;
      if (this.processError) onError(this.processError);
      else if (this.child.exitCode !== null || this.child.signalCode !== null)
        onExit();
    });
  }

  release(): void {
    this.child.stdin.write('continue\n');
  }

  async kill(): Promise<void> {
    if (this.child.exitCode === null && this.child.signalCode === null) {
      this.child.kill('SIGKILL');
    }
    await this.exited;
    this.lines.close();
  }
}
