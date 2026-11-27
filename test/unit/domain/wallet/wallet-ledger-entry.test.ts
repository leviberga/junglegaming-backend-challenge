import { describe, expect, it } from 'bun:test';

import { CurrencyMismatchError } from '../../../../src/domain/shared/errors/currency-mismatch.error';
import { InvalidWalletError } from '../../../../src/domain/shared/errors/invalid-wallet.error';
import { Money } from '../../../../src/domain/shared/value-objects/money';
import { WalletLedgerEntry } from '../../../../src/domain/wallet/wallet-ledger-entry';
import type { WalletLedgerEntryProps } from '../../../../src/domain/wallet/wallet-ledger-entry-props';

const createMoney = (amount: string, currency = 'BRL') =>
  Money.from({ amount, currency });

const validProps = (
  overrides: Partial<WalletLedgerEntryProps> = {},
): WalletLedgerEntryProps => ({
  id: 'entry-1',
  walletId: 'wallet-1',
  transactionId: 'transaction-1',
  direction: 'CREDIT',
  money: createMoney('50.00'),
  balanceBefore: createMoney('100.00'),
  balanceAfter: createMoney('150.00'),
  createdAt: new Date('2026-11-27T12:00:00.000Z'),
  ...overrides,
});

describe('WalletLedgerEntry', () => {
  describe('create', () => {
    it('should create a valid credit entry', () => {
      const entry = WalletLedgerEntry.create(validProps());

      expect(entry.direction).toBe('CREDIT');
      expect(entry.money.equals(createMoney('50.00'))).toBe(true);
      expect(entry.balanceBefore.equals(createMoney('100.00'))).toBe(true);
      expect(entry.balanceAfter.equals(createMoney('150.00'))).toBe(true);
      expect(entry.isBalanced()).toBe(true);
    });

    it('should create a valid debit entry', () => {
      const entry = WalletLedgerEntry.create(
        validProps({
          direction: 'DEBIT',
          money: createMoney('30.00'),
          balanceBefore: createMoney('100.00'),
          balanceAfter: createMoney('70.00'),
        }),
      );

      expect(entry.direction).toBe('DEBIT');
      expect(entry.isBalanced()).toBe(true);
    });

    it('should reject an inconsistent credit entry', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            balanceAfter: createMoney('140.00'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject an inconsistent debit entry', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            direction: 'DEBIT',
            balanceBefore: createMoney('100.00'),
            money: createMoney('30.00'),
            balanceAfter: createMoney('80.00'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject a zero amount', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            money: createMoney('0'),
            balanceBefore: createMoney('100.00'),
            balanceAfter: createMoney('100.00'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject mismatched currencies between money and balance', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            money: createMoney('50.00', 'USD'),
          }),
        ),
      ).toThrow(CurrencyMismatchError);
    });

    it('should reject mismatched currencies between balances', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            balanceAfter: createMoney('150.00', 'USD'),
          }),
        ),
      ).toThrow(CurrencyMismatchError);
    });

    it('should reject empty identifiers', () => {
      expect(() => WalletLedgerEntry.create(validProps({ id: ' ' }))).toThrow(
        InvalidWalletError,
      );

      expect(() =>
        WalletLedgerEntry.create(validProps({ walletId: '' })),
      ).toThrow(InvalidWalletError);

      expect(() =>
        WalletLedgerEntry.create(validProps({ transactionId: '' })),
      ).toThrow(InvalidWalletError);
    });

    it('should reject an invalid direction', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            direction: 'INVALID' as WalletLedgerEntryProps['direction'],
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject an invalid date', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            createdAt: new Date('invalid'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });
    it('should reject a negative balanceBefore', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            balanceBefore: createMoney('10').negate(),
            balanceAfter: createMoney('40'),
            money: createMoney('50'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject a negative balanceAfter', () => {
      expect(() =>
        WalletLedgerEntry.create(
          validProps({
            direction: 'DEBIT',
            balanceBefore: createMoney('10'),
            money: createMoney('20'),
            balanceAfter: createMoney('10').negate(),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });
  });

  describe('rehydrate', () => {
    it('should restore a persisted ledger entry', () => {
      const props = validProps();
      const entry = WalletLedgerEntry.rehydrate(props);

      expect(entry.id).toBe(props.id);
      expect(entry.walletId).toBe(props.walletId);
      expect(entry.transactionId).toBe(props.transactionId);
      expect(entry.direction).toBe(props.direction);
      expect(entry.money.equals(props.money)).toBe(true);
      expect(entry.balanceBefore.equals(props.balanceBefore)).toBe(true);
      expect(entry.balanceAfter.equals(props.balanceAfter)).toBe(true);
      expect(entry.createdAt.toISOString()).toBe(props.createdAt.toISOString());
      expect(entry.isBalanced()).toBe(true);
    });

    it('should restore an inconsistent entry without revalidating it', () => {
      const props = validProps({
        balanceAfter: createMoney('140.00'),
      });

      const entry = WalletLedgerEntry.rehydrate(props);

      expect(entry.balanceAfter.equals(createMoney('140.00'))).toBe(true);
      expect(entry.isBalanced()).toBe(false);
    });
  });

  describe('createdAt', () => {
    it('should return a copy of the original date', () => {
      const originalDate = new Date('2026-11-27T12:00:00.000Z');

      const entry = WalletLedgerEntry.create(
        validProps({ createdAt: originalDate }),
      );

      originalDate.setFullYear(2000);

      expect(entry.createdAt.toISOString()).toBe('2026-11-27T12:00:00.000Z');

      const returnedDate = entry.createdAt;
      returnedDate.setFullYear(2000);

      expect(entry.createdAt.toISOString()).toBe('2026-11-27T12:00:00.000Z');
    });
  });

  describe('isBalanced', () => {
    it('should return true for a valid entry', () => {
      const entry = WalletLedgerEntry.create(validProps());

      expect(entry.isBalanced()).toBe(true);
    });
  });
});
