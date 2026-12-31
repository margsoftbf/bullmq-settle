import type {} from 'expect';
import type { QueueAssertions } from './matchers/index.js';

export { queueMatchers } from './matchers/index.js';

declare module 'expect' {
  // The type parameters must repeat Jest's own declaration for the interfaces to merge.
  interface Matchers<R extends void | Promise<void>, T = unknown> extends QueueAssertions {}
}

declare global {
  namespace jest {
    interface Matchers<R, T = {}> extends QueueAssertions {}
  }
}
