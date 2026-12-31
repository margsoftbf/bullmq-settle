import { assertCount } from '../internal/assert-count.js';
import type { QueueEvent, QueueEventName } from '../internal/event-log.js';
import { readEvents } from '../timeline.js';
import type { InspectableQueue } from '../types.js';
import type { MatcherContext, MatcherResult } from './types.js';

const LEAVING_ACTIVE: ReadonlySet<QueueEventName> = new Set([
  'waiting',
  'delayed',
  'waiting-children',
  'completed',
  'failed',
  'removed',
]);

export async function toHaveStartedInOrder(
  this: MatcherContext,
  queue: InspectableQueue,
  names: string[],
): Promise<MatcherResult> {
  const events = await readEvents(queue);
  const nameById = new Map<string, string>();
  const startedIds = new Set<string>();
  const started: string[] = [];
  for (const { name, jobId, payload } of events) {
    if (name === 'added') {
      nameById.set(jobId, String(payload.name));
      startedIds.delete(jobId);
    }
    if (name !== 'active' || startedIds.has(jobId)) continue;
    startedIds.add(jobId);
    started.push(nameById.get(jobId) ?? jobId);
  }
  return {
    pass: JSON.stringify(started) === JSON.stringify(names),
    message: () =>
      `Expected jobs in queue "${queue.name}" ${this.isNot ? 'not ' : ''}to start in order ${JSON.stringify(names)}, but they started as ${JSON.stringify(started)}`,
  };
}

const findBusiestMoment = (events: readonly QueueEvent[]): string[] => {
  const active = new Set<string>();
  let busiest: string[] = [];
  for (const { name, jobId } of events) {
    if (LEAVING_ACTIVE.has(name)) active.delete(jobId);
    if (name !== 'active') continue;
    active.add(jobId);
    if (active.size > busiest.length) busiest = [...active];
  }
  return busiest;
};

export async function toHavePeakConcurrency(
  this: MatcherContext,
  queue: InspectableQueue,
  peak: number,
): Promise<MatcherResult> {
  assertCount('peak', peak);
  const busiest = findBusiestMoment(await readEvents(queue));
  return {
    pass: busiest.length === peak,
    message: () =>
      `Expected queue "${queue.name}" ${this.isNot ? 'not ' : ''}to have a peak concurrency of ${peak}, but it was ${busiest.length}${busiest.length > 0 ? ` (jobs ${busiest.join(', ')})` : ''}`,
  };
}

export async function toHaveDeduplicated(
  this: MatcherContext,
  queue: InspectableQueue,
  deduplicationId: string,
  times?: number,
): Promise<MatcherResult> {
  if (times !== undefined) assertCount('times', times);
  const events = await readEvents(queue);
  const actual = events.filter(
    ({ name, payload }) => name === 'deduplicated' && payload.deduplicationId === deduplicationId,
  ).length;
  return {
    pass: times === undefined ? actual > 0 : actual === times,
    message: () =>
      `Expected queue "${queue.name}" ${this.isNot ? 'not ' : ''}to deduplicate "${deduplicationId}"${times === undefined ? '' : ` ${times} times`}, but it did so ${actual} times`,
  };
}
