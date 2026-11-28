import { DomainError } from '../shared/errors/domain.error';
import type { Money } from '../shared/value-objects/money';
import { LedgerDirection } from './ledger-direction';
import type { CreateWagerTransactionProps } from './create-wager-transaction-props';
import type { WagerTransactionProps } from './wager-transaction-props';
import { InvalidTransactionStateError } from './invalid-transaction-state.error';
import { WagerTransactionKind } from './wager-transaction-kind';
import { WagerTransactionStatus } from './wager-transaction-status';

class InvalidWagerTransactionError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_WAGER_TRANSACTION');
  }
}

export class WagerTransaction {
  private readonly props: WagerTransactionProps;

  private constructor(props: WagerTransactionProps) {
    this.props = {
      ...props,
      createdAt: new Date(props.createdAt),
      processedAt: props.processedAt ? new Date(props.processedAt) : undefined,
    };
  }

  static create(props: CreateWagerTransactionProps): WagerTransaction {
    if (props.kind === WagerTransactionKind.OPENING) {
      throw new InvalidWagerTransactionError(
        'OPENING transactions must be created internally',
      );
    }

    this.validateRequiredFields(props);

    if (!props.money.isPositive()) {
      throw new InvalidWagerTransactionError(
        'Transaction amount must be positive',
      );
    }

    if (
      this.requiresReferenceFor(props.kind) &&
      !props.referenceExternalTransactionId?.trim()
    ) {
      throw new InvalidWagerTransactionError(
        'This transaction kind requires an external reference',
      );
    }

    if (
      !this.canReferenceFor(props.kind) &&
      props.referenceExternalTransactionId !== undefined
    ) {
      throw new InvalidWagerTransactionError(
        'This transaction kind cannot have an external reference',
      );
    }

    if (
      props.referenceExternalTransactionId !== undefined &&
      !props.referenceExternalTransactionId.trim()
    ) {
      throw new InvalidWagerTransactionError(
        'External reference transaction ID cannot be empty',
      );
    }

    return new WagerTransaction({
      ...props,
      status: WagerTransactionStatus.PENDING,
    });
  }

  static createOpening(props: CreateWagerTransactionProps): WagerTransaction {
    if (props.kind !== WagerTransactionKind.OPENING) {
      throw new InvalidWagerTransactionError(
        'Opening factory only accepts OPENING transactions',
      );
    }

    this.validateRequiredFields(props);

    if (!props.money.isPositive()) {
      throw new InvalidWagerTransactionError(
        'Opening transaction amount must be positive',
      );
    }

    if (props.referenceExternalTransactionId !== undefined) {
      throw new InvalidWagerTransactionError(
        'Opening transaction cannot have an external reference',
      );
    }

    return new WagerTransaction({
      ...props,
      status: WagerTransactionStatus.PENDING,
    });
  }

  static rehydrate(props: WagerTransactionProps): WagerTransaction {
    return new WagerTransaction(props);
  }

  private static validateRequiredFields(
    props: CreateWagerTransactionProps,
  ): void {
    const requiredFields = [
      props.id,
      props.providerId,
      props.externalTransactionId,
      props.idempotencyKey,
      props.payloadHash,
      props.walletId,
      props.playerId,
      props.roundId,
      props.gameId,
    ];

    if (requiredFields.some((value) => !value?.trim())) {
      throw new InvalidWagerTransactionError(
        'Transaction required fields cannot be empty',
      );
    }

    if (
      !(props.createdAt instanceof Date) ||
      Number.isNaN(props.createdAt.getTime())
    ) {
      throw new InvalidWagerTransactionError(
        'Transaction creation date is invalid',
      );
    }

    if (!props.money) {
      throw new InvalidWagerTransactionError('Transaction money is required');
    }
  }

  private static requiresReferenceFor(kind: WagerTransactionKind): boolean {
    return (
      kind === WagerTransactionKind.REFUND ||
      kind === WagerTransactionKind.ROLLBACK
    );
  }

  private static canReferenceFor(kind: WagerTransactionKind): boolean {
    return kind === WagerTransactionKind.WIN || this.requiresReferenceFor(kind);
  }

  get id(): string {
    return this.props.id;
  }

  get providerId(): string {
    return this.props.providerId;
  }

  get externalTransactionId(): string {
    return this.props.externalTransactionId;
  }

  get idempotencyKey(): string {
    return this.props.idempotencyKey;
  }

  get payloadHash(): string {
    return this.props.payloadHash;
  }

  get walletId(): string {
    return this.props.walletId;
  }

  get playerId(): string {
    return this.props.playerId;
  }

  get roundId(): string {
    return this.props.roundId;
  }

  get gameId(): string {
    return this.props.gameId;
  }

  get kind(): WagerTransactionKind {
    return this.props.kind;
  }

  get money(): Money {
    return this.props.money;
  }

  get resultBalance(): Money | undefined {
    return this.props.resultBalance;
  }

  get referenceExternalTransactionId(): string | undefined {
    return this.props.referenceExternalTransactionId;
  }

  get status(): WagerTransactionStatus {
    return this.props.status;
  }

  get referenceTransactionId(): string | undefined {
    return this.props.referenceTransactionId;
  }

  get failureCode(): string | undefined {
    return this.props.failureCode;
  }

  get createdAt(): Date {
    return new Date(this.props.createdAt);
  }

  get processedAt(): Date | undefined {
    return this.props.processedAt
      ? new Date(this.props.processedAt)
      : undefined;
  }

  isTerminal(): boolean {
    return (
      this.props.status === WagerTransactionStatus.PROCESSED ||
      this.props.status === WagerTransactionStatus.REJECTED ||
      this.props.status === WagerTransactionStatus.FAILED
    );
  }

  affectsBalance(): boolean {
    return this.props.kind !== WagerTransactionKind.LOSS;
  }

  requiresReference(): boolean {
    return WagerTransaction.requiresReferenceFor(this.props.kind);
  }

  hasReferenceToResolve(): boolean {
    return (
      WagerTransaction.canReferenceFor(this.props.kind) &&
      !!this.props.referenceExternalTransactionId?.trim()
    );
  }

  matchesPayload(payloadHash: string): boolean {
    return this.props.payloadHash === payloadHash;
  }

  setResultBalanceSnapshot(balance: Money): void {
    this.ensureNewPending();
    this.validateBalance(balance);

    if (this.props.resultBalance) {
      throw new InvalidWagerTransactionError(
        'Result balance snapshot has already been set',
      );
    }

    this.props.resultBalance = balance;
  }

  markPendingReference(): void {
    this.ensureNewPending();

    if (!this.hasReferenceToResolve()) {
      throw new InvalidWagerTransactionError(
        'This transaction has no external reference to resolve',
      );
    }

    this.props.status = WagerTransactionStatus.PENDING_REFERENCE;
  }

  markProcessed(at: Date, referenceTransactionId?: string): void {
    this.ensureNewPending();
    this.validateProcessing(at, referenceTransactionId);
    this.props.status = WagerTransactionStatus.PROCESSED;
    this.props.referenceTransactionId = referenceTransactionId;
    this.props.processedAt = new Date(at);
  }

  completePendingReference(
    balance: Money,
    processedAt: Date,
    referenceTransactionId: string,
  ): void {
    this.ensurePendingReference();
    this.validateBalance(balance);
    this.validateProcessing(processedAt, referenceTransactionId);
    const at = new Date(processedAt);
    this.props.resultBalance = balance;
    this.props.status = WagerTransactionStatus.PROCESSED;
    this.props.referenceTransactionId = referenceTransactionId;
    this.props.processedAt = at;
  }

  rejectPendingReference(balance: Money, failureCode: string): void {
    this.ensurePendingReference();
    this.validateBalance(balance);
    this.validateFailureCode(failureCode);
    this.props.resultBalance = balance;
    this.props.status = WagerTransactionStatus.REJECTED;
    this.props.failureCode = failureCode;
  }

  private validateProcessing(at: Date, referenceTransactionId?: string): void {
    if (
      (this.requiresReference() || this.hasReferenceToResolve()) &&
      !referenceTransactionId?.trim()
    ) {
      throw new InvalidWagerTransactionError(
        'A reference transaction ID is required',
      );
    }

    if (
      !WagerTransaction.canReferenceFor(this.props.kind) &&
      referenceTransactionId !== undefined
    ) {
      throw new InvalidWagerTransactionError(
        'This transaction kind cannot have an internal reference',
      );
    }

    if (
      referenceTransactionId !== undefined &&
      !referenceTransactionId.trim()
    ) {
      throw new InvalidWagerTransactionError(
        'Reference transaction ID cannot be empty',
      );
    }

    this.validateDate(at);
  }

  reject(code: string): void {
    this.ensureNewPending();
    this.validateFailureCode(code);

    this.props.status = WagerTransactionStatus.REJECTED;
    this.props.failureCode = code;
  }

  fail(code: string): void {
    this.ensureNewPending();
    this.validateFailureCode(code);

    this.props.status = WagerTransactionStatus.FAILED;
    this.props.failureCode = code;
  }

  private ensureNewPending(): void {
    if (this.props.status !== WagerTransactionStatus.PENDING) {
      throw new InvalidTransactionStateError(
        `Cannot change transaction from status ${this.props.status}`,
      );
    }
  }

  private ensurePendingReference(): void {
    if (this.props.status !== WagerTransactionStatus.PENDING_REFERENCE) {
      throw new InvalidTransactionStateError(
        `Cannot resume transaction from status ${this.props.status}`,
      );
    }
    if (!this.props.resultBalance) {
      throw new InvalidWagerTransactionError(
        'Pending reference requires an existing result balance snapshot',
      );
    }
  }

  private validateBalance(balance: Money): void {
    if (!balance || balance.isNegative()) {
      throw new InvalidWagerTransactionError(
        'Result balance must not be negative',
      );
    }
  }

  private validateFailureCode(code: string): void {
    if (!code?.trim()) {
      throw new InvalidWagerTransactionError('Failure code cannot be empty');
    }
  }

  private validateDate(date: Date): void {
    if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
      throw new InvalidWagerTransactionError('Processing date is invalid');
    }

    if (date.getTime() < this.props.createdAt.getTime()) {
      throw new InvalidWagerTransactionError(
        'Processing date cannot be before creation date',
      );
    }
  }

  ledgerDirectionFor(
    reference?: WagerTransaction,
  ): LedgerDirection | undefined {
    switch (this.props.kind) {
      case WagerTransactionKind.OPENING:
        return LedgerDirection.CREDIT;

      case WagerTransactionKind.WIN:
        if (reference && reference.kind !== WagerTransactionKind.BET) {
          throw new InvalidWagerTransactionError(
            'WIN must reference a BET transaction',
          );
        }

        return LedgerDirection.CREDIT;

      case WagerTransactionKind.BET:
        return LedgerDirection.DEBIT;

      case WagerTransactionKind.LOSS:
        return undefined;

      case WagerTransactionKind.REFUND:
        if (!reference || reference.kind !== WagerTransactionKind.BET) {
          throw new InvalidWagerTransactionError(
            'REFUND must reference a BET transaction',
          );
        }

        return LedgerDirection.CREDIT;

      case WagerTransactionKind.ROLLBACK:
        if (!reference) {
          throw new InvalidWagerTransactionError(
            'ROLLBACK requires a reference transaction',
          );
        }

        switch (reference.kind) {
          case WagerTransactionKind.BET:
            return LedgerDirection.CREDIT;

          case WagerTransactionKind.WIN:
          case WagerTransactionKind.REFUND:
            return LedgerDirection.DEBIT;

          default:
            throw new InvalidWagerTransactionError(
              'ROLLBACK must reference a BET, WIN or REFUND transaction',
            );
        }
    }
  }
}
