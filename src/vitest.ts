import type { QueueAssertions } from './matchers/index.js';

export { queueMatchers } from './matchers/index.js';

declare module 'vitest' {
  // The type parameters must repeat Vitest's own declaration for the interfaces to merge.
  interface Matchers<
    R extends void | Promise<void> = void | Promise<void>,
    T = unknown,
  > extends QueueAssertions {}
}
