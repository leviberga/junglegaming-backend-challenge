export async function withCleanupPreservingError<T>(
  description: string,
  operation: () => Promise<T>,
  cleanup: () => Promise<void>,
): Promise<T> {
  let result!: T;
  let operationFailed = false;
  let operationError: unknown;

  try {
    result = await operation();
  } catch (error) {
    operationFailed = true;
    operationError = error;
  }

  let cleanupFailed = false;
  let cleanupError: unknown;
  try {
    await cleanup();
  } catch (error) {
    cleanupFailed = true;
    cleanupError = error;
  }

  if (cleanupFailed) {
    if (operationFailed) {
      console.error(`${description} cleanup failed`, cleanupError);
    } else {
      throw cleanupError;
    }
  }

  if (operationFailed) {
    throw operationError;
  }

  return result;
}
