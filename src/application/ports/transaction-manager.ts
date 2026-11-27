export interface TransactionManager {
  runInTransaction<T>(operation: () => Promise<T>): Promise<T>;

  flush(): Promise<void>;
}
