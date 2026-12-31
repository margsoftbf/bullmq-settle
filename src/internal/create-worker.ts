import { existsSync } from 'node:fs';
import { extname } from 'node:path';
import type { Job, WorkerOptions } from 'bullmq';
import type { InspectableQueue } from '../types.js';
import { toBlockingConnection } from './connection.js';
import { TrackedWorker, type ProcessorOf, type WorkerOf } from './tracked-worker.js';
import { forgetWorkerError, rememberWorkerError } from './worker-errors.js';

export type OwnWorkerOptions = Omit<WorkerOptions, 'connection' | 'prefix'>;

const isPositive = (value: number): boolean => value > 0;
const isNotNegative = (value: number): boolean => value >= 0;

const OPTION_RULES = [
  { option: 'concurrency', isValid: (value: number) => value >= 1, rule: 'at least 1' },
  { option: 'maxStalledCount', isValid: isNotNegative, rule: '0 or more' },
  { option: 'maxStartedAttempts', isValid: isNotNegative, rule: '0 or more' },
  { option: 'stalledInterval', isValid: isPositive, rule: 'more than 0' },
  { option: 'drainDelay', isValid: isPositive, rule: 'more than 0' },
] as const;

type NumericOptions = Partial<Record<(typeof OPTION_RULES)[number]['option'], number>>;

// BullMQ validates its options and the processor file after it has connected, and a constructor that
// throws leaves nothing to close.
const assertWorkerOptions = (options: NumericOptions): void => {
  for (const { option, isValid, rule } of OPTION_RULES) {
    const value = options[option];
    if (value === undefined || (Number.isFinite(value) && isValid(value))) continue;
    throw new RangeError(`"${option}" must be ${rule}, got ${value}`);
  }
};

const PROCESSOR_EXTENSIONS = ['.js', '.ts', '.flow', '.cjs', '.mjs'];

const assertProcessorFile = (file: string | URL): void => {
  const hasExtension = file instanceof URL || PROCESSOR_EXTENSIONS.includes(extname(file));
  const path = hasExtension ? file : `${file}.js`;
  if (existsSync(path)) return;
  throw new Error(`The processor file "${path.toString()}" does not exist`);
};

// An explicit undefined would replace the default of BullMQ and fail its validation.
const withoutUndefined = (options: OwnWorkerOptions): OwnWorkerOptions =>
  Object.fromEntries(Object.entries<unknown>(options).filter(([, value]) => value !== undefined));

export const createWorker = <J extends Job>(
  queue: InspectableQueue<J>,
  processor: ProcessorOf<J> | null,
  options: OwnWorkerOptions = {},
  onError?: (error: Error) => void,
): WorkerOf<J> => {
  assertWorkerOptions(options);
  if (typeof processor === 'string' || processor instanceof URL) assertProcessorFile(processor);
  const worker = new TrackedWorker<J['data'], J['returnvalue'], J['name']>(queue.name, processor, {
    ...withoutUndefined(options),
    connection: toBlockingConnection(queue.opts.connection),
    prefix: queue.opts.prefix,
  });
  forgetWorkerError(queue);
  // Without a listener Node would crash the process.
  worker.on('error', (error) => {
    rememberWorkerError(queue, error);
    onError?.(error);
  });
  return worker;
};
