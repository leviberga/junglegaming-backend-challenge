import { describe, expect, it } from 'bun:test';

import { InvalidWalletError } from '../../../../src/domain/shared/errors/invalid-wallet.error';
import { InsufficientFundsError } from '../../../../src/domain/shared/errors/insufficient-funds.error';
import { CurrencyMismatchError } from '../../../../src/domain/shared/errors/currency-mismatch.error';
import { Money } from '../../../../src/domain/shared/value-objects/money';
import { Wallet } from '../../../../src/domain/wallet/wallet';
import type { OpenWalletProps } from '../../../../src/domain/wallet/open-wallet-props';
import type { WalletProps } from '../../../../src/domain/wallet/wallet-props';
import { MoneyOverflowError } from '../../../../src/domain/shared/errors/money-overflow.error';

const createMoney = (amount: string, currency = 'BRL') =>
  Money.from({ amount, currency });

const validOpenProps = (
  overrides: Partial<OpenWalletProps> = {},
): OpenWalletProps => ({
  id: 'wallet-1',
  playerId: 'player-1',
  initialBalance: createMoney('100.00'),
  at: new Date('2026-11-27T12:00:00.000Z'),
  openingTransactionId: 'transaction-1',
  openingEntryId: 'entry-1',
  ...overrides,
});

describe('Wallet', () => {
  describe('open', () => {
    it('should open a wallet with a positive initial balance', () => {
      const { wallet, openingEntry } = Wallet.open(validOpenProps());

      expect(wallet.id).toBe('wallet-1');
      expect(wallet.playerId).toBe('player-1');
      expect(wallet.balance.equals(createMoney('100.00'))).toBe(true);
      expect(wallet.version).toBe(1);
      expect(openingEntry).not.toBeNull();
      expect(openingEntry?.direction).toBe('CREDIT');
      expect(openingEntry?.balanceBefore.isZero()).toBe(true);
      expect(openingEntry?.balanceAfter.equals(createMoney('100.00'))).toBe(
        true,
      );
      expect(openingEntry?.isBalanced()).toBe(true);
    });

    it('should open a wallet with zero balance without creating a ledger entry', () => {
      const { wallet, openingEntry } = Wallet.open(
        validOpenProps({
          initialBalance: createMoney('0'),
          openingTransactionId: undefined,
          openingEntryId: undefined,
        }),
      );

      expect(wallet.balance.isZero()).toBe(true);
      expect(wallet.version).toBe(1);
      expect(openingEntry).toBeNull();
    });

    it('should reject a negative initial balance', () => {
      expect(() =>
        Wallet.open(
          validOpenProps({
            initialBalance: createMoney('10').negate(),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject a positive balance without opening identifiers', () => {
      expect(() =>
        Wallet.open(
          validOpenProps({
            openingTransactionId: undefined,
          }),
        ),
      ).toThrow(InvalidWalletError);

      expect(() =>
        Wallet.open(
          validOpenProps({
            openingEntryId: undefined,
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject empty opening identifiers for a positive balance', () => {
      expect(() =>
        Wallet.open(
          validOpenProps({
            openingTransactionId: ' ',
          }),
        ),
      ).toThrow(InvalidWalletError);

      expect(() =>
        Wallet.open(
          validOpenProps({
            openingEntryId: '',
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject opening identifiers when the initial balance is zero', () => {
      expect(() =>
        Wallet.open(
          validOpenProps({
            initialBalance: createMoney('0'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });

    it('should reject invalid wallet identifiers', () => {
      expect(() => Wallet.open(validOpenProps({ id: ' ' }))).toThrow(
        InvalidWalletError,
      );

      expect(() => Wallet.open(validOpenProps({ playerId: '' }))).toThrow(
        InvalidWalletError,
      );
    });

    it('should reject an invalid creation date', () => {
      expect(() =>
        Wallet.open(
          validOpenProps({
            at: new Date('invalid'),
          }),
        ),
      ).toThrow(InvalidWalletError);
    });
    it('should expose the wallet currency', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(wallet.currency).toBe('BRL');
    });
  });

  describe('rehydrate', () => {
    it('should restore a wallet from its persisted state', () => {
      const props: WalletProps = {
        id: 'wallet-1',
        playerId: 'player-1',
        balance: createMoney('250.00'),
        version: 5,
        createdAt: new Date('2026-11-20T12:00:00.000Z'),
        updatedAt: new Date('2026-11-27T12:00:00.000Z'),
      };

      const wallet = Wallet.rehydrate(props);

      expect(wallet.id).toBe(props.id);
      expect(wallet.playerId).toBe(props.playerId);
      expect(wallet.balance.equals(props.balance)).toBe(true);
      expect(wallet.version).toBe(5);
      expect(wallet.createdAt.toISOString()).toBe('2026-11-20T12:00:00.000Z');
      expect(wallet.updatedAt.toISOString()).toBe('2026-11-27T12:00:00.000Z');
    });

    it('should not revalidate business rules when restoring persisted state', () => {
      const props: WalletProps = {
        id: 'wallet-1',
        playerId: 'player-1',
        balance: createMoney('10.00').negate(),
        version: 0,
        createdAt: new Date('2026-11-20T12:00:00.000Z'),
        updatedAt: new Date('2026-11-27T12:00:00.000Z'),
      };

      const wallet = Wallet.rehydrate(props);

      expect(wallet.balance.isNegative()).toBe(true);
      expect(wallet.version).toBe(0);
    });
  });

  describe('date immutability', () => {
    it('should return copies of its dates', () => {
      const { wallet } = Wallet.open(validOpenProps());

      const createdAt = wallet.createdAt;
      const updatedAt = wallet.updatedAt;

      createdAt.setFullYear(2000);
      updatedAt.setFullYear(2000);

      expect(wallet.createdAt.getFullYear()).toBe(2026);
      expect(wallet.updatedAt.getFullYear()).toBe(2026);
    });
  });

  describe('credit', () => {
    it('should credit the wallet and increment its version', () => {
      const { wallet } = Wallet.open(validOpenProps());

      const entry = wallet.credit(
        createMoney('50.00'),
        'transaction-2',
        'entry-2',
        new Date('2026-11-27T13:00:00.000Z'),
      );

      expect(wallet.balance.equals(createMoney('150.00'))).toBe(true);
      expect(wallet.version).toBe(2);
      expect(entry.direction).toBe('CREDIT');
      expect(entry.balanceBefore.equals(createMoney('100.00'))).toBe(true);
      expect(entry.balanceAfter.equals(createMoney('150.00'))).toBe(true);
      expect(entry.isBalanced()).toBe(true);
      expect(wallet.updatedAt.toISOString()).toBe('2026-11-27T13:00:00.000Z');
    });

    it('should reject zero or negative credits', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.credit(createMoney('0'), 'transaction-2', 'entry-2', new Date()),
      ).toThrow(InvalidWalletError);

      expect(() =>
        wallet.credit(
          createMoney('10').negate(),
          'transaction-2',
          'entry-2',
          new Date(),
        ),
      ).toThrow(InvalidWalletError);
    });
    it('should preserve wallet state when credit causes money overflow', () => {
      const { wallet } = Wallet.open(
        validOpenProps({
          initialBalance: createMoney('99999999999999999.99'),
        }),
      );

      const previousUpdatedAt = wallet.updatedAt.toISOString();

      expect(() =>
        wallet.credit(
          createMoney('0.01'),
          'transaction-2',
          'entry-2',
          new Date('2026-11-27T13:00:00.000Z'),
        ),
      ).toThrow(MoneyOverflowError);

      expect(wallet.balance.equals(createMoney('99999999999999999.99'))).toBe(
        true,
      );
      expect(wallet.version).toBe(1);
      expect(wallet.updatedAt.toISOString()).toBe(previousUpdatedAt);
    });
  });

  describe('debit', () => {
    it('should debit the wallet and increment its version', () => {
      const { wallet } = Wallet.open(validOpenProps());

      const entry = wallet.debit(
        createMoney('30.00'),
        'transaction-2',
        'entry-2',
        new Date('2026-11-27T13:00:00.000Z'),
      );

      expect(wallet.balance.equals(createMoney('70.00'))).toBe(true);
      expect(wallet.version).toBe(2);
      expect(entry.direction).toBe('DEBIT');
      expect(entry.balanceBefore.equals(createMoney('100.00'))).toBe(true);
      expect(entry.balanceAfter.equals(createMoney('70.00'))).toBe(true);
      expect(entry.isBalanced()).toBe(true);
    });

    it('should allow a debit that makes the balance exactly zero', () => {
      const { wallet } = Wallet.open(validOpenProps());

      const entry = wallet.debit(
        createMoney('100.00'),
        'transaction-2',
        'entry-2',
        new Date(),
      );

      expect(wallet.balance.isZero()).toBe(true);
      expect(wallet.version).toBe(2);
      expect(entry.isBalanced()).toBe(true);
    });

    it('should reject a debit that exceeds the balance', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.debit(
          createMoney('150.00'),
          'transaction-2',
          'entry-2',
          new Date('2026-11-27T13:00:00.000Z'),
        ),
      ).toThrow(InsufficientFundsError);

      expect(wallet.balance.equals(createMoney('100.00'))).toBe(true);
      expect(wallet.version).toBe(1);
      expect(wallet.updatedAt.toISOString()).toBe('2026-11-27T12:00:00.000Z');
    });

    it('should reject zero or negative debits', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.debit(createMoney('0'), 'transaction-2', 'entry-2', new Date()),
      ).toThrow(InvalidWalletError);

      expect(() =>
        wallet.debit(
          createMoney('10').negate(),
          'transaction-2',
          'entry-2',
          new Date(),
        ),
      ).toThrow(InvalidWalletError);
    });
    it('should reject a debit with a different currency without changing wallet state', () => {
      const { wallet } = Wallet.open(validOpenProps());

      const initialBalance = wallet.balance;
      const initialVersion = wallet.version;
      const initialUpdatedAt = wallet.updatedAt;

      expect(() =>
        wallet.debit(
          createMoney('10.00', 'USD'),
          'transaction-2',
          'entry-2',
          new Date('2026-11-27T13:00:00.000Z'),
        ),
      ).toThrow(CurrencyMismatchError);

      expect(wallet.balance.equals(initialBalance)).toBe(true);
      expect(wallet.version).toBe(initialVersion);
      expect(wallet.updatedAt).toEqual(initialUpdatedAt);
    });
  });

  describe('movement validation', () => {
    it('should reject a movement with a different currency', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.credit(
          createMoney('10', 'USD'),
          'transaction-2',
          'entry-2',
          new Date(),
        ),
      ).toThrow(CurrencyMismatchError);
    });

    it('should reject empty movement identifiers', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.credit(createMoney('10'), ' ', 'entry-2', new Date()),
      ).toThrow(InvalidWalletError);

      expect(() =>
        wallet.debit(createMoney('10'), 'transaction-2', '', new Date()),
      ).toThrow(InvalidWalletError);
    });

    it('should reject an invalid movement date', () => {
      const { wallet } = Wallet.open(validOpenProps());

      expect(() =>
        wallet.credit(
          createMoney('10'),
          'transaction-2',
          'entry-2',
          new Date('invalid'),
        ),
      ).toThrow(InvalidWalletError);
    });
  });

  describe('ledger reconciliation', () => {
    it('should keep the wallet balance consistent with its ledger entries', () => {
      const { wallet, openingEntry } = Wallet.open(validOpenProps());

      const debitEntry = wallet.debit(
        createMoney('30.00'),
        'transaction-2',
        'entry-2',
        new Date('2026-11-27T13:00:00.000Z'),
      );

      const creditEntry = wallet.credit(
        createMoney('20.00'),
        'transaction-3',
        'entry-3',
        new Date('2026-11-27T14:00:00.000Z'),
      );

      const secondDebitEntry = wallet.debit(
        createMoney('10.00'),
        'transaction-4',
        'entry-4',
        new Date('2026-11-27T15:00:00.000Z'),
      );

      const entries = [openingEntry, debitEntry, creditEntry, secondDebitEntry];

      let reconstructedBalance = Money.zero('BRL');

      for (const entry of entries) {
        expect(entry).not.toBeNull();

        if (!entry) continue;

        expect(entry.isBalanced()).toBe(true);
        expect(entry.balanceBefore.equals(reconstructedBalance)).toBe(true);

        reconstructedBalance =
          entry.direction === 'CREDIT'
            ? reconstructedBalance.add(entry.money)
            : reconstructedBalance.subtract(entry.money);

        expect(entry.balanceAfter.equals(reconstructedBalance)).toBe(true);
      }

      expect(wallet.balance.equals(reconstructedBalance)).toBe(true);
      expect(wallet.balance.equals(createMoney('80.00'))).toBe(true);
      expect(wallet.version).toBe(4);
    });
  });
});
