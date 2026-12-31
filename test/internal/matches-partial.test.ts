import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { matchesPartial } from '../../src/internal/matches-partial.js';

describe('matchesPartial', () => {
  it.each([
    ['no expectation', { a: 1 }, undefined],
    ['a subset of keys', { a: 1, b: 2 }, { a: 1 }],
    ['nested objects', { user: { id: 1, name: 'x' } }, { user: { id: 1 } }],
    ['objects inside arrays', { items: [{ id: 1, qty: 2 }] }, { items: [{ id: 1 }] }],
    ['null', { a: null }, { a: null }],
    ['primitives', 5, 5],
    ['an undefined key that is missing', { a: 1 }, { b: undefined }],
    ['undefined in an array, which JSON saves as null', [null], [undefined]],
    ['a Date saved as text', { at: '2026-12-31T00:00:00.000Z' }, { at: new Date('2026-12-31') }],
    ['asymmetric matchers', { id: 'abc' }, { id: expect.any(String) as string }],
  ])('accepts %s', (_, actual, expected) => {
    expect(matchesPartial(actual, expected)).toBe(true);
  });

  it.each([
    ['a different value', { a: 1 }, { a: 2 }],
    ['a missing key', {}, { a: null }],
    ['an undefined key that has a value', { a: 1 }, { a: undefined }],
    ['undefined in an array that has a value', [1], [undefined]],
    ['a hole in an array that has a value', [1, 2], new Array<number>(2)],
    ['a shorter array', { items: [1, 2] }, { items: [1] }],
    ['a different order in an array', [1, 2], [2, 1]],
    ['a string instead of a number', { a: '1' }, { a: 1 }],
    ['null instead of an object', { a: null }, { a: {} }],
    ['an array instead of an object', { a: [] }, { a: {} }],
    ['a failing asymmetric matcher', { id: 1 }, { id: expect.any(String) as string }],
    ['an inherited key', {}, { toString: 'x' }],
  ])('rejects %s', (_, actual, expected) => {
    expect(matchesPartial(actual, expected)).toBe(false);
  });

  it.each([
    /x/,
    new Map([['a', 1]]),
    new Set([1]),
    new Error('x'),
    Promise.resolve({ a: 1 }),
    Number.NaN,
    Infinity,
    1n,
    Symbol('x'),
    () => 1,
  ])('throws for %s, which would otherwise match anything or nothing', (expected) => {
    expect(() => matchesPartial({ a: 1 }, { a: expected })).toThrow(TypeError);
  });

  it('leaves no unhandled rejection behind an asynchronous matcher', async () => {
    const rejecting = { asymmetricMatch: () => Promise.reject(new Error('late')) };
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    onTestFinished(() => {
      process.off('unhandledRejection', unhandled);
    });

    expect(() => matchesPartial(1, rejecting)).toThrow(TypeError);
    await new Promise(setImmediate);

    expect(unhandled).not.toHaveBeenCalled();
  });

  it('throws for an asynchronous matcher instead of treating its promise as a match', () => {
    const asyncMatcher = { asymmetricMatch: () => Promise.resolve(false) };

    expect(() => matchesPartial(1, asyncMatcher)).toThrow('synchronous matchers');
  });
});
