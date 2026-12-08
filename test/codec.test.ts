import { describe, expect, it } from 'vitest';
import { decode, encode } from '../src/codec.js';

describe('codec', () => {
  it('round-trips bytes as plain Uint8Array, dates and nested values', () => {
    const value = {
      input: new Uint8Array([1, 2, 3]),
      at: new Date('2026-01-02T03:04:05.678Z'),
      nested: { list: [new Uint8Array([9]), 'x', 1.5, null], flag: true },
    };
    const decoded = decode<typeof value>(encode(value));
    expect(decoded).toEqual(value);
    expect(Buffer.isBuffer(decoded.input)).toBe(false);
    expect(decoded.input).toBeInstanceOf(Uint8Array);
    expect(Buffer.isBuffer(decoded.nested.list[0])).toBe(false);
    expect(decoded.at).toBeInstanceOf(Date);
  });
});
