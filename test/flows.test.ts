import { FlowProducer, Queue } from 'bullmq';
import { describe, expect, it, onTestFinished } from 'vitest';
import {
  FlowFailedError,
  formatFlow,
  readFlow,
  waitForFlow,
  waitForJobState,
  waitForJob,
  WaitTimeoutError,
} from '../src/index.js';
import { connection, createGate, createQueue, startWorker } from './setup.js';

const createFlowProducer = (): FlowProducer => {
  const producer = new FlowProducer({ connection });
  onTestFinished(() => producer.close());
  return producer;
};

describe('waitForFlow', () => {
  it('returns the whole tree with results from every queue', async () => {
    const orders = createQueue<object, string>();
    const payments = createQueue<object, string>();
    startWorker(orders, async (job) => {
      const values = Object.values(await job.getChildrenValues<string>());
      return `order after ${values.sort().join(' and ')}`;
    });
    startWorker(payments, (job) => Promise.resolve(job.name));
    const flow = await createFlowProducer().add({
      name: 'order',
      queueName: orders.name,
      children: [
        { name: 'charge', queueName: payments.name, opts: { delay: 3_600_000 } },
        { name: 'invoice', queueName: payments.name },
      ],
    });

    const result = await waitForFlow([orders, payments], flow, { skipDelays: true });

    expect(result).toMatchObject({
      name: 'order',
      state: 'completed',
      returnvalue: 'order after charge and invoice',
      children: [
        { name: 'charge', state: 'completed', returnvalue: 'charge' },
        { name: 'invoice', state: 'completed', returnvalue: 'invoice' },
      ],
    });
  });

  it('knows the results of jobs that were already removed', async () => {
    const queue = createQueue<object, string>({ defaultJobOptions: { removeOnComplete: true } });
    startWorker(queue, (job) => Promise.resolve(`${job.name} done`));
    const flow = await createFlowProducer().add({
      name: 'parent',
      queueName: queue.name,
      opts: { removeOnComplete: true },
      children: [{ name: 'child', queueName: queue.name, opts: { removeOnComplete: true } }],
    });

    const result = await waitForFlow([queue], flow);

    expect(result.returnvalue).toBe('parent done');
    expect(result.children[0]?.returnvalue).toBe('child done');
  });

  it('rejects with the tree when a child fails its parent', async () => {
    const queue = createQueue();
    startWorker(queue, (job) =>
      job.name === 'charge' ? Promise.reject(new Error('card declined')) : Promise.resolve(),
    );
    const flow = await createFlowProducer().add({
      name: 'order',
      queueName: queue.name,
      children: [
        { name: 'charge', queueName: queue.name, opts: { failParentOnFailure: true } },
        { name: 'invoice', queueName: queue.name },
      ],
    });

    const error: unknown = await waitForFlow([queue], flow).catch((reason: unknown) => reason);

    expect(error).toBeInstanceOf(FlowFailedError);
    expect((error as FlowFailedError).message).toContain('Flow "order" failed\n  order (');
    expect((error as FlowFailedError).message).toContain(': failed, card declined');
    expect((error as FlowFailedError).flow.children[0]?.failedReason).toBe('card declined');
  });

  it('completes when the parent ignores a failed child', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, (job) =>
      job.name === 'optional' ? Promise.reject(new Error('skipped')) : Promise.resolve('ok'),
    );
    const flow = await createFlowProducer().add({
      name: 'main',
      queueName: queue.name,
      children: [
        { name: 'optional', queueName: queue.name, opts: { ignoreDependencyOnFailure: true } },
      ],
    });

    const result = await waitForFlow([queue], flow);

    expect([result.state, result.children[0]?.state]).toEqual(['completed', 'failed']);
  });

  it('shows which child blocks a parent that will never run', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('boom')));
    const flow = await createFlowProducer().add({
      name: 'parent',
      queueName: queue.name,
      children: [{ name: 'child', queueName: queue.name }],
    });

    await expect.poll(() => queue.getFailedCount()).toBe(1);

    const waiting = waitForFlow([queue], flow, { timeout: 100 });

    await expect(waiting).rejects.toThrow(WaitTimeoutError);
    await expect(waiting).rejects.toThrow(
      `parent (${queue.name}): waiting-children\n    child (${queue.name}): failed, boom`,
    );
  });

  it('names the queue that has no worker', async () => {
    const parents = createQueue();
    const children = createQueue();
    startWorker(parents, () => Promise.resolve());
    const flow = await createFlowProducer().add({
      name: 'parent',
      queueName: parents.name,
      children: [{ name: 'child', queueName: children.name }],
    });

    const waiting = waitForFlow([parents, children], flow, { timeout: 100 });

    await expect(waiting).rejects.toThrow(
      `child (${children.name}): waiting\nQueue "${children.name}" (no worker is connected to the queue)`,
    );
    await expect(waiting).rejects.not.toThrow(`Queue "${parents.name}"`);
  });

  it('tells queues with the same name apart when it names the cause', async () => {
    const parents = createQueue();
    const children = new Queue(parents.name, { connection, prefix: `${parents.name}-children` });
    onTestFinished(async () => {
      await children.obliterate({ force: true });
      await children.close();
    });
    const gate = createGate();
    startWorker(children, () => gate.opened);
    onTestFinished(gate.open);
    const flow = await createFlowProducer().add({
      name: 'parent',
      queueName: parents.name,
      children: [{ name: 'child', queueName: children.name, prefix: children.opts.prefix }],
    });
    await waitForJobState(children, flow.children?.[0]?.job.id ?? '', 'active');

    await expect(waitForFlow([parents, children], flow, { timeout: 100 })).rejects.toThrow(
      /child \(.*\): active$/,
    );
  });

  it('explains a job that was removed before the flow was read', async () => {
    const queue = createQueue();
    const flows = createFlowProducer();
    const { job } = await flows.add({
      name: 'parent',
      queueName: queue.name,
      children: [{ name: 'child', queueName: queue.name, opts: { removeOnComplete: true } }],
    });
    startWorker(queue, () => Promise.resolve());
    await waitForJob(queue, job);
    const flow = await flows.getFlow({ id: job.id ?? '', queueName: queue.name });

    await expect(waitForFlow([queue], flow)).rejects.toThrow('Read the flow before you start');
    await expect(readFlow([queue], flow)).rejects.toThrow(TypeError);
  });

  it('asks for a missing queue', async () => {
    const parents = createQueue();
    const children = createQueue();
    const flow = await createFlowProducer().add({
      name: 'parent',
      queueName: parents.name,
      children: [{ name: 'child', queueName: children.name }],
    });

    await expect(waitForFlow([parents], flow)).rejects.toThrow(
      `The flow has a job in queue "${children.qualifiedName}"`,
    );
  });
});

describe('waitForFlow with queues that share a name', () => {
  it('tells them apart by prefix', async () => {
    const queue = createQueue();
    const namesake = new Queue(queue.name, { connection, prefix: 'other' });
    onTestFinished(async () => {
      await namesake.obliterate();
      await namesake.close();
    });
    startWorker(queue, () => Promise.resolve('done'));
    const flow = await createFlowProducer().add({ name: 'order', queueName: queue.name });

    const result = await waitForFlow([namesake, queue], flow);

    expect(result.returnvalue).toBe('done');
    await expect(waitForFlow([namesake], flow)).rejects.toThrow(TypeError);
  });
});

describe('formatFlow', () => {
  it('indents nested jobs', () => {
    const leaf = { queueName: 'q', jobId: '1', state: 'completed', children: [] };

    expect(
      formatFlow({
        ...leaf,
        name: 'a',
        children: [{ ...leaf, name: 'b', children: [{ ...leaf, name: 'c' }] }],
      }),
    ).toBe('  a (q): completed\n    b (q): completed\n      c (q): completed');
  });
});
