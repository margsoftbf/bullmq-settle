import type { JobNotAddedError, JobSchedulerNotFoundError, UnexpectedJobError } from '../errors.js';

type AssertionErrorClass =
  typeof JobNotAddedError | typeof UnexpectedJobError | typeof JobSchedulerNotFoundError;

export const captureMessage = async (
  assertion: Promise<unknown>,
  ExpectedError: AssertionErrorClass,
): Promise<string | undefined> => {
  try {
    await assertion;
    return undefined;
  } catch (error) {
    if (error instanceof ExpectedError) return error.message;
    throw error;
  }
};
