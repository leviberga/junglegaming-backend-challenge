export interface OpenWalletInput {
  playerId: string;
  initialBalance: {
    amount: string;
    currency: string;
  };
}
