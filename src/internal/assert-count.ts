export const assertCount = (name: string, value: number): void => {
  if (Number.isInteger(value) && value >= 0) return;
  throw new TypeError(`"${name}" must be zero or a positive integer, got ${value}`);
};
