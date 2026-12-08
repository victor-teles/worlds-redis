import type { QueuePrefix, ValidQueueName } from '@workflow/world';
import { SPEC_VERSION_SINGLE_ORCHESTRATOR } from '@workflow/world';
import { inject } from 'vitest';
import { type RedisWorldOptions, resolveConfig } from '../src/config.js';
import type { WorldContext } from '../src/context.js';
import { createKeys } from '../src/keys.js';
import { createQueue, type RedisQueue } from '../src/queue/queue.js';
import { createConnections } from '../src/redis.js';
import { uniquePrefix } from './helpers.js';

export const PREFIX = '__wkf_workflow_' as QueuePrefix;
export const QUEUE = '__wkf_workflow_queue-test' as ValidQueueName;
export const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;

export interface TestQueue {
  queue: RedisQueue;
  ctx: WorldContext;
  close(): Promise<void>;
}

/**
 * The World's queue on the test Redis, with its own context: the queue
 * tests need `start()` without the storage `world.start()` re-enqueues
 * from. Fast polling; pass `keyPrefix` to share a queue between instances.
 */
export function createTestQueue(options: RedisWorldOptions = {}): TestQueue {
  const config = resolveConfig({
    url: inject('redisUrl'),
    keyPrefix: uniquePrefix('queue'),
    pollIntervalMs: 50,
    ...options,
  });
  const connections = createConnections(config);
  const ctx: WorldContext = {
    config,
    redis: connections.redis,
    keys: createKeys(config.keyPrefix),
    signals: connections.signals,
    now: () => Date.now(),
  };
  const queue = createQueue(ctx);
  return {
    queue,
    ctx,
    async close() {
      await queue.close();
      await connections.close();
    },
  };
}

/** Polls `read` until `ready` holds, or fails after `timeoutMs`. */
export async function until<T>(
  read: () => T | Promise<T>,
  ready: (value: T) => boolean,
  timeoutMs = 10_000
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await read();
    if (ready(value)) return value;
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting; last value ${JSON.stringify(value)}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** A promise the test resolves, to hold a delivery open. */
export function held() {
  let release: () => void = () => {};
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { release, released };
}

export interface Delivery {
  body: Record<string, unknown>;
  messageId: string;
  attempt: number;
  deliveryCount?: number;
  createdAt?: Date;
  invocationStartedAt?: number;
  queueName: string;
}

/**
 * Registers an in-process handler on `queue` that records each delivery
 * and answers with `respond` (default: acknowledge).
 */
export function recordDeliveries(
  queue: RedisQueue,
  respond: (delivery: Delivery) => unknown = () => undefined,
  prefix: QueuePrefix = PREFIX
) {
  const deliveries: Delivery[] = [];
  const handler = queue.createQueueHandler(prefix, async (message, meta) => {
    const delivery: Delivery = {
      body: message as Record<string, unknown>,
      messageId: meta.messageId,
      attempt: meta.attempt,
      deliveryCount: meta.deliveryCount,
      createdAt: meta.createdAt,
      invocationStartedAt: meta.invocationStartedAt,
      queueName: meta.queueName,
    };
    deliveries.push(delivery);
    return respond(delivery);
  });
  queue.registerHandler(prefix, handler);
  return {
    deliveries,
    of: (runId: string) => deliveries.filter((d) => d.body.runId === runId),
  };
}

/** The stored message hash, for assertions on queue state. */
export async function storedMessage(
  test: TestQueue,
  messageId: string
): Promise<Record<string, string>> {
  return test.ctx.redis.hgetall(test.ctx.keys.queueMessage(messageId));
}
