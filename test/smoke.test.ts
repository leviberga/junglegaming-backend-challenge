import { describe, expect, test } from 'bun:test';

describe('Bun Test Runner', () => {
  test('should execute tests successfully', () => {
    const result = 2 + 2;

    expect(result).toBe(4);
  });
});
