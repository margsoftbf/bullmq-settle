interface AsymmetricMatcher {
  asymmetricMatch: (actual: unknown) => unknown;
  toAsymmetricMatcher?: () => string;
}

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

export const isAsymmetricMatcher = (value: unknown): value is AsymmetricMatcher =>
  isObject(value) && typeof value.asymmetricMatch === 'function';

const hasToJson = (value: unknown): value is { toJSON: () => unknown } =>
  isObject(value) && typeof value.toJSON === 'function';

const isStoredAsJson = (value: unknown): boolean => {
  if (typeof value === 'number') return Number.isFinite(value);
  if (['function', 'symbol', 'bigint'].includes(typeof value)) return false;
  // Objects such as Map, Error or a promise that nobody awaited have no keys to compare, so they would
  // match every object.
  return !isObject(value) || Object.prototype.toString.call(value) === '[object Object]';
};

const assertComparable = (value: unknown): void => {
  if (isStoredAsJson(value)) return;
  throw new TypeError(
    `Cannot compare job data with ${String(value)}: BullMQ stores job data as JSON`,
  );
};

const matchesAsymmetric = (actual: unknown, matcher: AsymmetricMatcher): boolean => {
  const result = matcher.asymmetricMatch(actual);
  if (typeof result !== 'boolean') {
    // A rejected promise that nobody handles would stop the test process.
    Promise.resolve(result).catch(() => undefined);
    throw new TypeError('Only synchronous matchers that return a boolean are supported');
  }
  return result;
};

const matchesArray = (actual: unknown, expected: unknown[]): boolean =>
  Array.isArray(actual) &&
  actual.length === expected.length &&
  // JSON saves undefined in an array as null.
  Array.from(expected).every((item, index) =>
    item === undefined ? actual[index] === null : matchesPartial(actual[index], item),
  );

const matchesKey = (actual: Record<string, unknown>, key: string, expected: unknown): boolean => {
  const value = Object.hasOwn(actual, key) ? actual[key] : undefined;
  if (value === undefined || expected === undefined) return value === expected;
  return matchesPartial(value, expected);
};

const matchesObject = (actual: unknown, expected: Record<string, unknown>): boolean =>
  isObject(actual) &&
  Object.entries(expected).every(([key, value]) => matchesKey(actual, key, value));

export const matchesPartial = (actual: unknown, expected: unknown): boolean => {
  if (expected === undefined) return true;
  if (isAsymmetricMatcher(expected)) return matchesAsymmetric(actual, expected);
  // BullMQ stores job data as JSON, so a Date has to be compared as the string it was saved as.
  if (hasToJson(expected)) return matchesPartial(actual, expected.toJSON());
  assertComparable(expected);
  if (Array.isArray(expected)) return matchesArray(actual, expected);
  if (isObject(expected)) return matchesObject(actual, expected);
  return actual === expected;
};
