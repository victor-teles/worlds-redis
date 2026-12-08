import { afterEach, describe, expect, it } from 'vitest';
import { CLAIM_RECOVER_LIMIT, QUEUE_CLAIM } from '../src/lua/queue.js';
import { evalScriptBuffer, unwrapReply } from '../src/redis.js';
import { newRunId } from './helpers.js';
import {
  createTestQueue,
  held,
  QUEUE,
  recordDeliveries,
  type TestQueue,
  until,
} from './queue-helpers.js';

/**
 * How claims are triggered: bounded lapsed-lease recovery, delayed wakes
 * that move the poll timer up, and wakes a full process ignores.
 */
describe('queue wakes and claims', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  const claim = async (test: TestQueue, max: number, visibilityMs: number) =>
    unwrapReply(
      QUEUE_CLAIM,
      await evalScriptBuffer(
        test.ctx.redis,
        QUEUE_CLAIM,
        [],
        [test.ctx.keys.prefix, max, visibilityMs, 10_000, 'dead', '1']
      )
    );

  /** Counts this queue's `QUEUE_CLAIM` calls from now on. */
  function countClaims(test: TestQueue) {
    const counter = { claims: 0 };
    // Whichever ioredis method runs scripts: count calls naming the SHA.
    const redis = test.ctx.redis as unknown as Record<
      string,
      (...args: unknown[]) => unknown
    >;
    for (const method of ['evalsha', 'evalshaBuffer', 'callBuffer', 'call']) {
      const original = redis[method]!.bind(redis);
      redis[method] = (...args: unknown[]) => {
        if (args.slice(0, 2).includes(QUEUE_CLAIM.sha)) counter.claims++;
        return original(...args);
      };
    }
    return counter;
  }

  it('returns at most CLAIM_RECOVER_LIMIT lapsed leases per claim and asks for another claim', async () => {
    const test = make({ skipWorkers: true });
    const total = CLAIM_RECOVER_LIMIT + 7;
    await Promise.all(
      Array.from({ length: total }, () =>
        test.queue.queue(QUEUE, { runId: newRunId() })
      )
    );
    // A worker claims everything and dies; its leases lapse at once.
    const taken = await claim(test, total, 1);
    expect(taken.length - 1).toBe(total);
    await new Promise((resolve) => setTimeout(resolve, 10));

    const { redis, keys } = test.ctx;
    const first = await claim(test, 0, 1_000);
    expect(await redis.zcard(keys.queueInflight())).toBe(7);
    expect(await redis.zcard(keys.queueDue())).toBe(CLAIM_RECOVER_LIMIT);
    // Hit the limit: due now, so the worker claims again at once.
    expect(Number(String(first[0]))).toBeLessThanOrEqual(Date.now() + 1_000);

    await claim(test, 0, 1_000);
    expect(await redis.zcard(keys.queueInflight())).toBe(0);
    expect(await redis.zcard(keys.queueDue())).toBe(total);
  });

  it('publishes the due time of a delayed message and delivers it near that time, not at the next poll', async () => {
    const test = make({ pollIntervalMs: 10_000 });
    const { deliveries } = recordDeliveries(test.queue);
    await test.queue.start();
    // Let the first claim schedule its (10 s) poll.
    await new Promise((resolve) => setTimeout(resolve, 50));

    const payloads: string[] = [];
    const unsubscribe = await test.ctx.signals.subscribe(
      test.ctx.keys.wakeQueueChannel(),
      (payload) => payloads.push(payload)
    );
    const sentAt = Date.now();
    await test.queue.queue(QUEUE, { runId: newRunId() }, { delaySeconds: 0.3 });
    await until(
      () => deliveries.length,
      (n) => n === 1,
      5_000
    );
    const latency = Date.now() - sentAt;
    unsubscribe();
    expect(latency).toBeGreaterThanOrEqual(250);
    expect(latency).toBeLessThan(2_000);
    expect(payloads).toHaveLength(1);
    expect(Number(payloads[0])).toBeGreaterThan(sentAt);
  });

  it('delivers a delayed requeue ({ timeoutSeconds }) near its due time', async () => {
    const test = make({ pollIntervalMs: 10_000 });
    const { deliveries } = recordDeliveries(test.queue, (d) =>
      d.attempt === 1 ? { timeoutSeconds: 1 } : undefined
    );
    await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    const firstAt = Date.now();
    await until(
      () => deliveries.length,
      (n) => n === 2,
      5_000
    );
    expect(Date.now() - firstAt).toBeLessThan(3_000);
  });

  it('runs no claim on a wake while every slot is taken, then claims when a delivery finishes', async () => {
    const consumer = make({ workerConcurrency: 1, pollIntervalMs: 10_000 });
    const producer = make({
      keyPrefix: consumer.ctx.config.keyPrefix,
      skipWorkers: true,
    });
    const gate = held();
    const { deliveries } = recordDeliveries(consumer.queue, async () => {
      await gate.released;
    });
    await consumer.queue.start();
    await producer.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );

    const counter = countClaims(consumer);
    for (let i = 0; i < 10; i++) {
      await producer.queue.queue(QUEUE, { runId: newRunId() });
    }
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(counter.claims).toBe(0);
    expect(deliveries).toHaveLength(1);

    gate.release();
    await until(
      () => deliveries.length,
      (n) => n === 11
    );
    // Each finishing delivery claimed the next (the counter does count).
    expect(counter.claims).toBeGreaterThanOrEqual(10);
  });
});
