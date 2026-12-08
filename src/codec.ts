import { Decoder, Encoder } from 'cbor-x';

/**
 * Payload encoding. Every value the runtime hands the World (event data,
 * entity inputs and outputs, metadata) is stored as CBOR, encoded and
 * decoded here in Node only: Lua never decodes a payload (D7).
 *
 * CBOR keeps `Uint8Array`, `Date`, `undefined` and nested objects intact,
 * which JSON does not.
 */
const encoder = new Encoder({
  useRecords: false,
  mapsAsObjects: true,
  tagUint8Array: false,
});
const decoder = new Decoder({
  useRecords: false,
  mapsAsObjects: true,
});

export function encode(value: unknown): Buffer {
  return encoder.encode(value);
}

/**
 * Decodes CBOR, returning byte strings as plain `Uint8Array` (never Node
 * `Buffer`): the runtime compares and serializes them as `Uint8Array`.
 */
export function decode<T = unknown>(bytes: Uint8Array): T {
  return toPlainBytes(decoder.decode(bytes)) as T;
}

/** Decodes an optional stored blob; `null`/empty means absent. */
export function decodeOptional<T = unknown>(
  bytes: Uint8Array | null | undefined
): T | undefined {
  if (bytes === null || bytes === undefined || bytes.length === 0) {
    return undefined;
  }
  return decode<T>(bytes);
}

/** Copies every `Buffer` in a decoded value into a plain `Uint8Array`. */
export function toPlainBytes(value: unknown): unknown {
  if (value instanceof Uint8Array) {
    return Buffer.isBuffer(value) ? new Uint8Array(value) : value;
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) value[i] = toPlainBytes(value[i]);
    return value;
  }
  if (
    value !== null &&
    typeof value === 'object' &&
    Object.getPrototypeOf(value) === Object.prototype
  ) {
    const record = value as Record<string, unknown>;
    for (const key of Object.keys(record)) {
      record[key] = toPlainBytes(record[key]);
    }
  }
  return value;
}
