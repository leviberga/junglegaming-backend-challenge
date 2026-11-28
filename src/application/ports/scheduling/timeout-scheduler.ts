export const TIMEOUT_SCHEDULER = Symbol('TIMEOUT_SCHEDULER');

export interface ScheduledTimeout {
  cancel(): void;
}

export interface TimeoutScheduler {
  schedule(callback: () => void, delayMs: number): ScheduledTimeout;
}
