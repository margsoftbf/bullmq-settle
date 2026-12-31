import type { Job, JobNode } from 'bullmq';
import { FlowFailedError, WaitTimeoutError, type FlowResult } from './errors.js';
import { describeCause } from './internal/diagnose-queue.js';
import { readEventLog, type QueueEvent } from './internal/event-log.js';
import { resolveJobId } from './internal/job-id.js';
import { createOutcomeReader, readOutcome } from './internal/job-outcome.js';
import { pollUntil, type CheckResult } from './internal/poll-until.js';
import { settleWithin } from './internal/settle-within.js';
import { promoteById } from './promote-delayed.js';
import type { InspectableQueue } from './types.js';
import type { WaitForJobOptions } from './wait-for-job.js';

const TREE_TIMEOUT = 500;

const findQueue = (queues: InspectableQueue[], job: Job): InspectableQueue => {
  const queue = queues.find(({ qualifiedName }) => qualifiedName === job.queueQualifiedName);
  if (queue) return queue;
  throw new TypeError(
    `The flow has a job in queue "${job.queueQualifiedName}", but only these queues were given: ${queues.map(({ qualifiedName }) => `"${qualifiedName}"`).join(', ')}`,
  );
};

// BullMQ's getFlow returns undefined for a job that was already removed, although its type denies it.
const listNodes = (node: JobNode | undefined): JobNode[] => {
  if (!node) {
    throw new TypeError(
      'A job of the flow is missing, because it was already removed. Read the flow before you start the workers.',
    );
  }
  return [node, ...(node.children ?? []).flatMap(listNodes)];
};

type HistoryReader = (queue: InspectableQueue) => Promise<readonly QueueEvent[]>;

const createHistoryCache = (): HistoryReader => {
  const histories = new Map<InspectableQueue, Promise<readonly QueueEvent[]>>();
  return (queue) => {
    const history = histories.get(queue) ?? readEventLog(queue);
    histories.set(queue, history);
    return history;
  };
};

const readNode = async (
  queues: InspectableQueue[],
  { job, children = [] }: JobNode,
  readHistory: HistoryReader,
): Promise<FlowResult> => {
  const queue = findQueue(queues, job);
  const jobId = resolveJobId(queue, job);
  const [reading, childResults] = await Promise.all([
    readOutcome(queue, jobId, () => readHistory(queue)),
    Promise.all(children.map((child) => readNode(queues, child, readHistory))),
  ]);
  const base = { name: job.name, queueName: job.queueName, jobId, children: childResults };

  if (!reading.outcome) return { ...base, state: reading.state };
  if (reading.outcome.status === 'completed') {
    return { ...base, state: 'completed', returnvalue: reading.outcome.returnvalue };
  }
  return { ...base, state: 'failed', failedReason: reading.outcome.failure.failedReason };
};

export const readFlow = async (queues: InspectableQueue[], flow: JobNode): Promise<FlowResult> => {
  listNodes(flow).forEach(({ job }) => findQueue(queues, job));
  return readNode(queues, flow, createHistoryCache());
};

const describeNode = ({ name, queueName, state, failedReason }: FlowResult): string =>
  `${name} (${queueName}): ${state}${failedReason ? `, ${failedReason}` : ''}`;

export const formatFlow = (flow: FlowResult, indent = '  '): string =>
  [
    `${indent}${describeNode(flow)}`,
    ...flow.children.map((child) => formatFlow(child, `${indent}  `)),
  ].join('\n');

const describeCauses = async (queues: InspectableQueue[], flow: JobNode): Promise<string> => {
  const jobs = listNodes(flow).map(({ job }) => job);
  const causes = await Promise.all(
    queues.map(async (queue) => {
      const ownJobs = jobs.filter((job) => findQueue(queues, job) === queue);
      const cause = await describeCause(
        queue,
        ownJobs.map((job) => resolveJobId(queue, job)),
      );
      return cause && `\nQueue "${queue.name}"${cause}`;
    }),
  );
  return causes.join('');
};

const describeFlow = async (queues: InspectableQueue[], flow: JobNode): Promise<string> => {
  const tree = await settleWithin(
    readFlow(queues, flow).catch(() => undefined),
    TREE_TIMEOUT,
  );
  return tree ? `\n${formatFlow(tree)}${await describeCauses(queues, flow)}` : '';
};

const promoteNodes = async (
  queues: InspectableQueue[],
  nodes: JobNode[],
  signal: AbortSignal,
): Promise<void> => {
  await Promise.all(
    nodes.map(({ job }) => {
      const queue = findQueue(queues, job);
      return promoteById(queue, resolveJobId(queue, job), signal);
    }),
  );
};

export const waitForFlow = async (
  queues: InspectableQueue[],
  flow: JobNode,
  { skipDelays = false, ...options }: WaitForJobOptions = {},
): Promise<FlowResult> => {
  const nodes = listNodes(flow);
  nodes.forEach(({ job }) => findQueue(queues, job));
  const rootQueue = findQueue(queues, flow.job);
  const reader = createOutcomeReader(rootQueue, resolveJobId(rootQueue, flow.job));

  const check = async (signal: AbortSignal): Promise<CheckResult<FlowResult>> => {
    const reading = await reader.read(signal);
    if (reading.outcome) return { done: true, value: await readFlow(queues, flow) };
    if (skipDelays) await promoteNodes(queues, nodes, signal);
    return { done: false, reason: `the root job is "${reading.state}"` };
  };

  try {
    const result = await pollUntil(
      check,
      options,
      async (reason, timeout) =>
        new WaitTimeoutError(
          `Flow "${flow.job.name}" did not finish within ${timeout} ms: ${reason}${await describeFlow(queues, flow)}`,
        ),
    );
    if (result.state === 'completed') return result;
    throw new FlowFailedError(`Flow "${flow.job.name}" failed\n${formatFlow(result)}`, result);
  } finally {
    await reader.close();
  }
};
