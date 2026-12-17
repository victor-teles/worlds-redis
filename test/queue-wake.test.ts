import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, describe, expect, it, vi } from 'vitest';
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
    vi.restoreAllMocks();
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

  it('starts polling through a rejected subscription and retries without another enqueue', async () => {
    const test = make();
    const producer = make({
      keyPrefix: test.ctx.keys.prefix,
      skipWorkers: true,
    });
    await producer.queue.queue(QUEUE, { runId: newRunId() });
    const { deliveries } = recordDeliveries(test.queue);
    const subscribe = vi
      .spyOn(test.ctx.signals, 'subscribe')
      .mockRejectedValueOnce(new Error('offline'));
    await Promise.all([test.queue.start(), test.queue.start()]);
    await until(
      () => deliveries.length,
      (n) => n === 1,
      1_000
    );
    await until(
      () => subscribe.mock.calls.length,
      (n) => n === 2,
      2_000
    );
    await until(
      () => test.ctx.redis.pubsub('NUMSUB', test.ctx.keys.wakeQueueChannel()),
      (result) => result[1] === 1
    );
  });

  it('clears rejected command setup and shares a fresh start', async () => {
    const test = make();
    const commands: Pick<typeof test.ctx.redis, 'call'> = test.ctx.redis;
    const setup = vi
      .spyOn(commands, 'call')
      .mockRejectedValueOnce(new Error('key setup failed'));
    const subscribe = vi.spyOn(test.ctx.signals, 'subscribe');
    const starts = await Promise.allSettled([
      test.queue.start(),
      test.queue.start(),
    ]);
    expect(starts.map((s) => s.status)).toEqual(['rejected', 'rejected']);
    expect(subscribe).not.toHaveBeenCalled();
    await Promise.all([test.queue.start(), test.queue.start()]);
    expect(setup.mock.calls.filter(([cmd]) => cmd === 'SET')).toHaveLength(2);
    expect(subscribe).toHaveBeenCalledOnce();
  });

  it('polls lazily and renews leases with a hanging subscription, then discards the late listener', async () => {
    const test = make({ visibilityTimeoutMs: 360, pollIntervalMs: 40 });
    const { redis, keys, signals } = test.ctx;
    const pending = held();
    const stop = vi.fn();
    const subscribe = vi
      .spyOn(signals, 'subscribe')
      .mockImplementation(async () => {
        await pending.released;
        return stop;
      });
    const timers = vi.spyOn(globalThis, 'setInterval');
    const gate = held();
    const { deliveries } = recordDeliveries(test.queue, () => gate.released);
    const counts = countClaims(test);
    try {
      const sent = await test.queue.queue(
        QUEUE,
        { runId: newRunId() },
        { delaySeconds: 0.15 }
      );
      await until(
        () => subscribe.mock.calls.length,
        (n) => n === 1,
        1000
      );
      const starts = Promise.all([test.queue.start(), test.queue.start()]);
      await expect(
        Promise.race([starts, delay(1000, 'stalled')])
      ).resolves.toEqual([undefined, undefined]);
      await until(
        () => deliveries.length,
        (n) => n === 1,
        1000
      );
      const expiry = () => redis.zscore(keys.queueInflight(), sent.messageId!);
      const initial = Number(await expiry());
      await until(expiry, (score) => Number(score) > initial + 360, 2000);
      expect(deliveries).toHaveLength(1);
      expect(timers.mock.calls.filter(([, ms]) => ms === 120)).toHaveLength(1);
      expect(subscribe).toHaveBeenCalledOnce();
      await expect(
        Promise.race([test.queue.close(), delay(1000, 'stalled')])
      ).resolves.toBeUndefined();
      const atClose = counts.claims;
      pending.release();
      await delay(150);
      expect(stop).toHaveBeenCalledOnce();
      expect(counts.claims).toBe(atClose);
      expect(await redis.zcard(keys.queueInflight())).toBe(0);
    } finally {
      gate.release();
      pending.release();
    }
  });

  it('cancels a scheduled subscription retry on close', async () => {
    const test = make();
    const subscribe = vi
      .spyOn(test.ctx.signals, 'subscribe')
      .mockRejectedValue(new Error('offline'));
    await test.queue.start();
    await test.queue.close();
    await delay(180);
    expect(subscribe).toHaveBeenCalledOnce();
  });

  it('polls while the actual subscriber is disconnected and restores the channel', async () => {
    const test = make({ pollIntervalMs: 40 });
    const { redis, keys } = test.ctx;
    const producer = make({ keyPrefix: keys.prefix, skipWorkers: true });
    const source: Pick<typeof redis, 'duplicate'> = redis;
    const duplicate = vi.spyOn(source, 'duplicate');
    const { deliveries } = recordDeliveries(test.queue);
    await producer.queue.queue(
      QUEUE,
      { runId: newRunId() },
      { delaySeconds: 0.35 }
    );
    await test.queue.start();
    const subscribed = () => redis.pubsub('NUMSUB', keys.wakeQueueChannel());
    await until(subscribed, (result) => result[1] === 1);
    const subscriber = duplicate.mock.results[0]!.value;
    // Keep the socket down past the due time. No producer publishes again.
    subscriber.options.retryStrategy = () => 800;
    const previous = subscriber.stream;
    previous.destroy();
    await until(
      () => deliveries.length,
      (n) => n === 1,
      2000
    );
    expect(await subscribed()).toEqual([keys.wakeQueueChannel(), 0]);
    await until(
      () => subscriber.stream !== previous && subscriber.status === 'ready',
      Boolean,
      3000
    );
    await until(subscribed, (result) => result[1] === 1);
    expect(deliveries).toHaveLength(1);
    expect(duplicate).toHaveBeenCalledOnce();
  });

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
