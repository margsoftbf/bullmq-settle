const lastErrors = new WeakMap<object, Error>();

export const rememberWorkerError = (queue: object, error: Error): void => {
  lastErrors.set(queue, error);
};

export const forgetWorkerError = (queue: object): void => {
  lastErrors.delete(queue);
};

export const getLastWorkerError = (queue: object): Error | undefined => lastErrors.get(queue);
