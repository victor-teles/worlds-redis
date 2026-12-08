import type { World, WorldCapabilities } from '@workflow/world';
import {
  mintedSpecVersion,
  reenqueueActiveRuns,
  resolveQueueNamespace,
} from '@workflow/world';
import { type RedisWorldOptions, resolveConfig } from './config.js';
import type { WorldContext } from './context.js';
import { createKeys } from './keys.js';
import { createQueue, type RedisQueue } from './queue/queue.js';
import { createConnections } from './redis.js';
import { createStorage } from './storage/index.js';
import { createStreamer } from './streamer.js';

export type RedisWorld = World &
  Pick<RedisQueue, 'registerHandler' | 'registerRoute'> & {
    start(): Promise<void>;
    close(): Promise<void>;
  };

/**
 * Creates a Redis World. Options override the `WORKFLOW_REDIS_*`
 * environment variables (see `config.ts`).
 *
 * The Workflow CLI requires this named export; it is the default export too.
 */
export function createWorld(options: RedisWorldOptions = {}): RedisWorld {
  const config = resolveConfig(options);
  const connections = createConnections(config);
  const ctx: WorldContext = {
    config,
    redis: connections.redis,
    keys: createKeys(config.keyPrefix),
    signals: connections.signals,
    now: () => Date.now(),
  };
  const storage = createStorage(ctx);
  const streamer = createStreamer(ctx);
  const queue = createQueue(ctx);

  // Capabilities fail closed: each flag is set only once its contract is
  // implemented and tested.
  const capabilities: WorldCapabilities = {
    inBandFence: true,
    rateLimits: true,
    hookRetention: { active: true },
    maxConcurrency: true,
    atomicStartHook: { active: true },
    hookResumeDedup: true,
    hookForceClaim: true,
    dynamicWorkflowCode: true,
  };

  return {
    specVersion: mintedSpecVersion(process.env, {
      inBandFence: capabilities.inBandFence === true,
      rateLimits: capabilities.rateLimits === true,
    }),
    capabilities,
    ...storage,
    ...streamer,
    ...queue,
    async start() {
      await queue.start();
      // This queue survives restarts, so no `queueLost`: a run's queued
      // messages still arrive, and this only re-wakes each active run.
      if (!config.skipWorkers) {
        await reenqueueActiveRuns(
          storage.runs,
          queue.queue,
          'better-world-redis',
          resolveQueueNamespace()
        );
      }
    },
    async close() {
      await queue.close();
      await streamer.close();
      await connections.close();
    },
  };
}

export default createWorld;
export type { RedisWorldConfig, RedisWorldOptions } from './config.js';
