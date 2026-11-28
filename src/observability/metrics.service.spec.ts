import { describe, expect, it } from 'bun:test';
import { DeadlockException } from '@mikro-orm/core';
import { MetricsService } from './metrics.service';

describe('MetricsService', () => {
  it('counts lock conflicts without counting unrelated errors', () => {
    const metrics = new MetricsService();
    metrics.error(new DeadlockException(new Error('deadlock')));
    metrics.error(new Error('other failure'));
    metrics.error(new Error('wrapped', { cause: { code: '55P03' } }));
    expect(metrics.snapshot().lockConflicts).toBe(2);
  });
});
