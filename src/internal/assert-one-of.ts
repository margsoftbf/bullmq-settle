export const assertOneOf = (name: string, value: string, allowed: readonly string[]): void => {
  if (allowed.includes(value)) return;
  throw new TypeError(`"${name}" must be one of ${allowed.join(', ')}, got "${value}"`);
};
