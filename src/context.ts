import type { Redis } from 'ioredis';
import type { RedisWorldConfig } from './config.js';
import type { Diagnostics } from './diagnostics.js';
import type { Keys } from './keys.js';
import type { Signals } from './redis.js';

/** What every part of one World instance shares. */
export interface WorldContext {
  readonly config: RedisWorldConfig;
  /** The command connection (storage scripts, queue scripts, streams). */
  readonly redis: Redis;
  readonly keys: Keys;
  readonly signals: Signals;
  /**
   * The World clock for storage decisions, in epoch milliseconds (D10): the
   * calling process's `Date.now()`, passed to storage scripts as an argument.
   * Queue scripts use Redis `TIME` instead.
   */
  now(): number;
  /** Where signals go; absent without a diagnostics sink. */
  readonly diagnostics?: Diagnostics;
}
