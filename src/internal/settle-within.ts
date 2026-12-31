export const settleWithin = async <T>(
  promise: Promise<T>,
  duration: number,
): Promise<T | undefined> => {
  let timer: NodeJS.Timeout | undefined;
  const expired = new Promise<undefined>((resolve) => {
    timer = setTimeout(resolve, duration, undefined);
  });

  try {
    return await Promise.race([promise, expired]);
  } finally {
    clearTimeout(timer);
  }
};

export const isDoneWithin = async (action: Promise<unknown>, duration: number): Promise<boolean> =>
  (await settleWithin(
    action.then(() => true),
    duration,
  )) ?? false;
