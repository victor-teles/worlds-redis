import { Redis } from 'ioredis';
import { ulid } from 'ulid';
import { inject } from 'vitest';
import type { RedisWorldOptions } from '../src/config.js';
import { createWorld, type RedisWorld } from '../src/index.js';

/** A key prefix no other test file or test uses. */
export function uniquePrefix(label = 'test'): string {
  return `t:${label}:${ulid().toLowerCase()}`;
}

/** A World on the test Redis, under its own prefix unless one is given. */
export function createTestWorld(options: RedisWorldOptions = {}): RedisWorld {
  return createWorld({
    url: inject('redisUrl'),
    keyPrefix: uniquePrefix(),
    ...options,
  });
}

/** A raw connection to the test Redis, for assertions on stored state. */
export function createTestRedis(): Redis {
  return new Redis(inject('redisUrl'), { lazyConnect: true });
}

export function newRunId(): string {
  return `wrun_${ulid()}`;
}
