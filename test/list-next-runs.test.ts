import { describe, expect, it } from 'vitest';
import { listNextRuns } from '../src/index.js';

const toText = (dates: Date[]): string[] => dates.map((date) => date.toISOString());

describe('listNextRuns', () => {
  it('skips the weekend and follows the change to summer time', () => {
    const runs = listNextRuns('0 7 * * 1-5', {
      tz: 'Europe/Warsaw',
      from: new Date('2026-03-26T12:00:00Z'),
      count: 3,
    });

    expect(toText(runs)).toEqual([
      '2026-03-27T06:00:00.000Z',
      '2026-03-30T05:00:00.000Z',
      '2026-03-31T05:00:00.000Z',
    ]);
  });

  it('starts after the given moment, not at it', () => {
    const from = new Date('2026-01-01T07:00:00Z');

    expect(toText(listNextRuns('0 7 * * *', { tz: 'UTC', from, count: 1 }))).toEqual([
      '2026-01-02T07:00:00.000Z',
    ]);
  });

  it('returns five runs from now by default', () => {
    const before = Date.now();
    const [first, ...rest] = listNextRuns('* * * * *');

    expect(first?.getTime()).toBeGreaterThan(before);
    expect(rest).toHaveLength(4);
  });

  it('explains what is wrong with a pattern', () => {
    expect(() => listNextRuns('0 7 * * 9', { tz: 'UTC' })).toThrow(
      /^"0 7 \* \* 9" in time zone "UTC" has no next run: .+/,
    );
  });

  it.each([
    ['a wrong pattern', () => listNextRuns('every day'), TypeError],
    ['an empty pattern', () => listNextRuns(''), TypeError],
    ['a wrong time zone', () => listNextRuns('0 7 * * *', { tz: 'Europe/Warsow' }), TypeError],
    ['a date that never comes', () => listNextRuns('0 0 30 2 *'), TypeError],
    ['a wrong count', () => listNextRuns('0 7 * * *', { count: 0 }), RangeError],
    ['a wrong date', () => listNextRuns('0 7 * * *', { from: new Date('x') }), RangeError],
  ])('throws for %s', (_, list, ErrorClass) => {
    expect(list).toThrow(ErrorClass);
  });
});
