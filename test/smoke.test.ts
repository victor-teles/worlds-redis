import { afterAll, describe, expect, it } from 'vitest';
import { createTestRedis, createTestWorld } from './helpers.js';

describe('scaffold', () => {
  const redis = createTestRedis();
  afterAll(async () => {
    await redis.quit();
  });

  it('connects, answers PING, and closes cleanly', async () => {
    expect(await redis.ping()).toBe('PONG');
    const world = createTestWorld();
    expect(typeof world.specVersion).toBe('number');
    await world.close();
  });

  it('closes a World that never connected', async () => {
    const world = createTestWorld();
    await world.close();
  });
});
