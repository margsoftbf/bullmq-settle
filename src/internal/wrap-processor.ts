type AnyProcessor = (...parameters: never[]) => Promise<unknown>;

// BullMQ passes an abort signal only to processors that declare a third parameter, so a wrapper has to
// report as many parameters as the original.
export const wrapProcessor = <P extends AnyProcessor>(original: P, wrapper: P): P =>
  Object.defineProperty(wrapper, 'length', { value: original.length });
