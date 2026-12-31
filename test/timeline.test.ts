import { once } from 'node:events';
import { connect, createServer, type AddressInfo } from 'node:net';
import { describe, expect, it, onTestFinished } from 'vitest';
import {
  EventHistoryError,
  formatTimeline,
  readEvents,
  waitForJob,
  waitForJobState,
  type QueueEvent,
} from '../src/index.js';
import { readEventLog } from '../src/internal/event-log.js';
import { connection, createQueue, idleQueue, startWorker } from './setup.js';

const createEvent = (event: Partial<QueueEvent>): QueueEvent => ({
  name: 'active',
  jobId: '1',
  timestamp: 1_000,
  payload: {},
  ...event,
});

const startSlowProxy = async (delay: number): Promise<{ port: number }> => {
  const server = createServer((client) => {
    const redis = connect(connection.port, connection.host);
    client.pipe(redis);
    redis.on('data', (chunk) => setTimeout(() => client.write(chunk), delay));
    client.on('close', () => redis.destroy());
    client.on('error', () => redis.destroy());
    redis.on('error', () => client.destroy());
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  onTestFinished(() => {
    server.close();
  });
  return { port: (server.address() as AddressInfo).port };
};

describe('readEvents', () => {
  it('returns the history of one job, also after it was removed', async () => {
    const queue = createQueue<object, string>();
    startWorker(queue, () => Promise.resolve('ok'));
    const job = await queue.add('welcome', {}, { removeOnComplete: true });
    await queue.add('other', {});
    await waitForJob(queue, job);

    const events = await readEvents(queue, job);

    expect(events.map(({ name }) => name)).toEqual(['added', 'waiting', 'active', 'completed']);
    expect(events.at(-1)?.payload.returnvalue).toBe('ok');
  });

  it('returns nothing for an unused queue', async () => {
    expect(await readEvents(createQueue())).toEqual([]);
  });

  it('fails instead of reporting an empty history when Redis does not answer', async () => {
    const unreachable = { ...idleQueue, opts: { connection: { host: '127.0.0.1', port: 1 } } };

    const reading = readEventLog(unreachable, 100);

    await expect(reading).rejects.toThrow(EventHistoryError);
    await expect(reading).rejects.toThrow('could not be read within 100 ms');
  });

  it('waits for a history that arrives late', async () => {
    const queue = createQueue();
    await queue.add('welcome', {});
    const proxy = await startSlowProxy(400);

    const events = await readEvents({
      name: queue.name,
      qualifiedName: queue.qualifiedName,
      opts: { connection: { host: '127.0.0.1', port: proxy.port } },
    });

    expect(events.map(({ name }) => name)).toEqual(['added', 'waiting']);
  });

  it('reads long histories completely', async () => {
    const queue = createQueue();
    await queue.addBulk(Array.from({ length: 1_500 }, () => ({ name: 'bulk', data: {} })));

    const events = await readEvents(queue);

    expect(events.filter(({ name }) => name === 'added')).toHaveLength(1_500);
  });
});

describe('formatTimeline', () => {
  it('aligns offsets and shows details', () => {
    const timeline = formatTimeline([
      createEvent({ name: 'added', payload: { name: 'welcome' } }),
      createEvent({ timestamp: 1_005 }),
      createEvent({ name: 'delayed', timestamp: 1_010, payload: { delay: 61_010 } }),
      createEvent({ name: 'progress', timestamp: 2_000, payload: { data: { done: 1 } } }),
      createEvent({ name: 'failed', timestamp: 2_100, payload: { failedReason: 'SMTP down' } }),
    ]);

    expect(timeline).toBe(
      [
        '     +0 ms  added welcome',
        '     +5 ms  active',
        '    +10 ms  delayed for 60000 ms',
        '  +1000 ms  progress {"done":1}',
        '  +1100 ms  failed SMTP down',
      ].join('\n'),
    );
  });

  it('labels events when they belong to several jobs', () => {
    expect(formatTimeline([createEvent({}), createEvent({ jobId: '2' })])).toBe(
      '  +0 ms  [1] active\n  +0 ms  [2] active',
    );
  });

  it('handles a history that is too long for the arguments of a function', () => {
    const events = Array.from({ length: 200_000 }, (_, index) => ({
      name: 'waiting' as const,
      jobId: '1',
      timestamp: index,
      payload: {},
    }));

    expect(formatTimeline(events).split('\n')).toHaveLength(events.length);
  });

  it('shortens long details', () => {
    const payload = { returnvalue: 'x'.repeat(1_000) };
    const event = { name: 'completed' as const, jobId: '1', timestamp: 0, payload };

    expect(formatTimeline([event])).toBe(`  +0 ms  completed ${'x'.repeat(300)}...`);
  });

  it('is empty without events', () => {
    expect(formatTimeline([])).toBe('');
  });
});

describe('timeout messages', () => {
  it('contain the timeline of the job', async () => {
    const queue = createQueue();
    startWorker(queue, () => Promise.reject(new Error('SMTP down')));
    const job = await queue.add('welcome', {}, { attempts: 2, backoff: 60_000 });

    await waitForJobState(queue, job, 'delayed');

    await expect(waitForJob(queue, job, { timeout: 100 })).rejects.toThrow(
      /its state is "delayed", use skipDelays to run it now\nTimeline:\n +\+0 ms +added welcome\n.*waiting\n.*active\n.*delayed for \d+ ms/,
    );
  });
});
