import { afterEach, describe, expect, it, vi } from 'vitest';
import { resolveConfig } from '../src/config.js';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_HANDOFF,
  QUEUE_REQUEUE,
} from '../src/lua/queue.js';
import { evalScript, evalScriptBuffer, unwrapReply } from '../src/redis.js';
import { newRunId, uniquePrefix } from './helpers.js';
import {
  createTestQueue,
  held,
  PREFIX,
  QUEUE,
  recordDeliveries,
  SPEC9,
  storedMessage,
  type TestQueue,
  until,
} from './queue-helpers.js';

/**
 * Delivery leases and idempotency keys, ported from the cases of
 * world-postgres's `queue-lease.test.ts` and `queue-dedupe.test.ts`.
 */
describe('queue leases', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  /** A worker that claims every due message and then dies. */
  async function claimAndDie(
    test: TestQueue,
    visibilityMs: number,
    token = 'dead'
  ) {
    const reply = unwrapReply(
      QUEUE_CLAIM,
      await evalScriptBuffer(
        test.ctx.redis,
        QUEUE_CLAIM,
        [],
        [test.ctx.keys.prefix, 10, visibilityMs, 100, token, '1']
      )
    );
    return (reply.slice(1) as Buffer[][]).map((row) => ({
      id: row[0]!.toString(),
      lease: row[1]!.toString(),
    }));
  }

  const settleWith = async (
    test: TestQueue,
    script: typeof QUEUE_ACK,
    id: string,
    lease: string,
    extra: (string | number)[]
  ) =>
    unwrapReply(
      script,
      await evalScript(
        test.ctx.redis,
        script,
        [],
        [test.ctx.keys.prefix, id, lease, ...extra]
      )
    )[0];

  it('redelivers with deliveryCount 2 after the consuming World closes mid-delivery', async () => {
    const keyPrefix = uniquePrefix('lease');
    const a = make({ keyPrefix });
    const gate = held();
    const byA = recordDeliveries(a.queue, () => gate.released);
    const runId = newRunId();
    const { messageId } = await a.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    await until(
      () => byA.deliveries.length,
      (n) => n === 1
    );
    // close() returns the message to due at once, keeping its gate.
    await a.close();
    const b = make({ keyPrefix });
    expect(await storedMessage(b, messageId!)).toMatchObject({
      state: 'due',
      deliveries: '1',
    });
    expect(
      await b.ctx.redis.zscore(b.ctx.keys.queueInflight(), messageId!)
    ).toBeNull();
    const byB = recordDeliveries(b.queue);
    await b.queue.start();
    await until(
      () => byB.deliveries.length,
      (n) => n === 1
    );
    expect(byB.deliveries[0]).toMatchObject({
      messageId,
      attempt: 2,
      deliveryCount: 2,
    });
    gate.release();
    await until(
      () => storedMessage(b, messageId!),
      (m) => Object.keys(m).length === 0
    );
  });

  it('redelivers the message of a worker that died mid-delivery once its lease lapses, and the dead lease cannot settle it', async () => {
    const keyPrefix = uniquePrefix('lease');
    const sender = make({ keyPrefix });
    const runId = newRunId();
    const { messageId } = await sender.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    const [dead] = await claimAndDie(sender, 200);
    expect(dead).toEqual({ id: messageId, lease: expect.any(String) });

    const gate = held();
    const b = make({ keyPrefix, visibilityTimeoutMs: 1_000 });
    const byB = recordDeliveries(b.queue, () => gate.released);
    await b.queue.start();
    await until(
      () => byB.deliveries.length,
      (n) => n === 1
    );
    expect(byB.deliveries[0]).toMatchObject({
      messageId,
      attempt: 2,
      deliveryCount: 2,
    });

    // The dead worker comes back: its lease no longer holds the message.
    expect(
      await settleWith(b, QUEUE_ACK, messageId!, dead!.lease, ['1', 32, 1000])
    ).toBe('lost');
    expect(
      await settleWith(b, QUEUE_HANDOFF, messageId!, dead!.lease, [])
    ).toBe('lost');
    expect(
      await settleWith(b, QUEUE_REQUEUE, messageId!, dead!.lease, [0, '', '0'])
    ).toBe('lost');
    expect(await storedMessage(b, messageId!)).toMatchObject({
      state: 'inflight',
      deliveries: '2',
    });
    // The successor still holds the run's gate.
    expect(
      await b.ctx.redis.hget(
        b.ctx.keys.queueGate(`__wkf_workflow_${runId}`),
        'owner'
      )
    ).toBe(messageId);

    gate.release();
    await until(
      () => storedMessage(b, messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(byB.deliveries).toHaveLength(1);
  });

  it('rejects late Redis commands even before another worker reclaims the expired lease', async () => {
    const test = make({ skipWorkers: true });
    const { redis, keys } = test.ctx;
    await test.queue.queue(QUEUE, { runId: newRunId() });
    const [claim] = await claimAndDie(test, 60_000);
    const { id, lease } = claim!;
    await redis.zadd(keys.queueInflight(), 'XX', 0, id);
    const before = await storedMessage(test, id);
    expect(
      unwrapReply(
        QUEUE_EXTEND,
        await evalScript(
          redis,
          QUEUE_EXTEND,
          [],
          [keys.prefix, 60_000, id, lease]
        )
      )
    ).toEqual([lease]);
    expect(await settleWith(test, QUEUE_ACK, id, lease, ['1', 32, 1000])).toBe(
      'lost'
    );
    expect(await storedMessage(test, id)).toEqual(before);
    expect(await redis.zscore(keys.queueInflight(), id)).toBe('0');
  });

  it('fences a dead successor and retains its pending wake and FIFO tail', async () => {
    const test = make({ skipWorkers: true });
    const { redis, keys } = test.ctx;
    const runId = newRunId();
    const gate = `__wkf_workflow_${runId}`;
    const payload = { runId, runSpecVersion: SPEC9 };
    const send = async (extra: Record<string, unknown> = {}) =>
      (await test.queue.queue(QUEUE, { ...payload, ...extra })).messageId!;
    const owner = await send();
    await claimAndDie(test, 60000, 'owner');
    const head = await send({ completeWaits: ['a'] });
    const tail = await send({ completeWaits: ['b'] });
    await claimAndDie(test, 60000, 'block');
    await settleWith(test, QUEUE_ACK, owner, 'owner:1', ['1', 32, 60000]);
    const [dead] = await claimAndDie(test, 60000);
    expect(dead!.id).toBe(head);
    const wake = await send();
    await claimAndDie(test, 60000, 'fold');
    expect(await redis.hget(keys.queueGate(gate), 'wake')).toBe(wake);
    await redis.zadd(keys.queueInflight(), 'XX', 0, head);
    await redis.zadd(keys.queueGateDrains(), 'XX', 0, gate);
    const [successor] = await claimAndDie(test, 60000, 'new');
    expect(successor!.id).toBe(head);
    expect(
      await settleWith(test, QUEUE_ACK, head, dead!.lease, ['1', 32, 60000])
    ).toBe('lost');
    expect(await redis.lrange(keys.queueGateWaiting(gate), 0, -1)).toEqual([
      tail,
    ]);
    expect(await redis.hget(keys.queueGate(gate), 'wake')).toBe(wake);
    expect(
      await settleWith(test, QUEUE_ACK, head, successor!.lease, [
        '1',
        32,
        60000,
      ])
    ).toBe('rerun');
    expect(await storedMessage(test, wake)).toEqual({});
    expect(
      await settleWith(test, QUEUE_ACK, head, successor!.lease, [
        '1',
        32,
        60000,
      ])
    ).toBe('acked');
    expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([tail]);
    expect(
      await redis.exists(keys.queueGateDrains(), keys.queueGateWaiting(gate))
    ).toBe(0);
  });

  it('renews the lease of a delivery that outlives the visibility timeout, and delivers it once', async () => {
    const keyPrefix = uniquePrefix('lease');
    // A lease long enough that a busy machine delaying one renewal (they
    // come every third of it) does not lapse it: three leases of handler.
    const a = make({ keyPrefix, visibilityTimeoutMs: 900 });
    const b = make({ keyPrefix, visibilityTimeoutMs: 900 });
    const byA = recordDeliveries(
      a.queue,
      () => new Promise((resolve) => setTimeout(resolve, 2_700))
    );
    const byB = recordDeliveries(
      b.queue,
      () => new Promise((resolve) => setTimeout(resolve, 2_700))
    );
    await Promise.all([a.queue.start(), b.queue.start()]);
    const { messageId } = await a.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => storedMessage(a, messageId!),
      (m) => Object.keys(m).length === 0,
      10_000
    );
    expect(byA.deliveries.length + byB.deliveries.length).toBe(1);
  });
});

describe('queue lease ownership and drain', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    vi.restoreAllMocks();
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  /** Lease warnings logged so far, as JSON. */
  function leaseWarnings() {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    return () =>
      warn.mock.calls
        .map((call) => JSON.stringify(call))
        .filter((line) => line.includes('lease_'));
  }

  it('reads the drain interval from options, then the environment, else 0, and refuses invalid values', () => {
    const env = { WORKFLOW_REDIS_DRAIN_TIMEOUT_MS: '2500' };
    expect(resolveConfig({}, {}).drainTimeoutMs).toBe(0);
    expect(resolveConfig({}, env).drainTimeoutMs).toBe(2_500);
    expect(resolveConfig({ drainTimeoutMs: 0 }, env).drainTimeoutMs).toBe(0);
    for (const value of ['-1', '1.5', 'soon']) {
      expect(() =>
        resolveConfig({}, { WORKFLOW_REDIS_DRAIN_TIMEOUT_MS: value })
      ).toThrow(/WORKFLOW_REDIS_DRAIN_TIMEOUT_MS/);
    }
    for (const value of [-1, 1.5, Number.NaN, 2 ** 31]) {
      expect(() => resolveConfig({ drainTimeoutMs: value }, {})).toThrow(
        /drainTimeoutMs/
      );
      expect(() => resolveConfig({ deliveryTimeoutMs: value }, {})).toThrow(
        /deliveryTimeoutMs/
      );
    }
  });

  it.each(['drain', 'delivery'])(
    'checks the %s deadline even if a handler stalls the timer',
    async (kind) => {
      leaseWarnings();
      const draining = kind === 'drain';
      const test = make({
        visibilityTimeoutMs: 2_000,
        drainTimeoutMs: draining ? 50 : 0,
        deliveryTimeoutMs: draining ? 0 : 50,
      });
      let closing: Promise<void> | undefined;
      test.queue.registerHandler(PREFIX, async () => {
        if (draining) closing = test.queue.close();
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 120);
        return Response.json({ ok: true });
      });
      const { messageId } = await test.queue.queue(QUEUE, {
        runId: newRunId(),
      });
      const stored = await until(
        () => storedMessage(test, messageId!),
        (m) => !m.state || (m.state === 'due' && m.deliveries === '1')
      );
      await closing;
      expect(stored).toMatchObject({
        state: 'due',
        failures: draining ? '0' : '1',
      });
      expect(stored.lastError).toBe(draining ? undefined : 'deadline');
    }
  );

  it('keeps one lease across several renewals of a slow inline delivery', async () => {
    const warnings = leaseWarnings();
    // Renewed every 300 ms: a busy machine delaying one renewal does not
    // lapse the lease.
    const test = make({ visibilityTimeoutMs: 900 });
    const gate = held();
    const { deliveries } = recordDeliveries(test.queue, () => gate.released);
    await test.queue.start();
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    const { redis, keys } = test.ctx;
    const scores: number[] = [];
    for (let i = 0; i < 5; i++) {
      await new Promise((resolve) => setTimeout(resolve, 600));
      scores.push(Number(await redis.zscore(keys.queueInflight(), messageId!)));
    }
    // Three lease lengths later: the same claim, renewed forward each time.
    expect(new Set(scores).size).toBeGreaterThanOrEqual(4);
    expect(scores).toEqual([...scores].sort((a, b) => a - b));
    expect(await storedMessage(test, messageId!)).toMatchObject({
      state: 'inflight',
      deliveries: '1',
    });
    gate.release();
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(deliveries).toHaveLength(1);
    expect(warnings()).toEqual([]);
  });

  it('drops the outcome of a delivery whose event loop stalled past its lease, though no one took the message', async () => {
    const warnings = leaseWarnings();
    const test = make({ visibilityTimeoutMs: 300 });
    const { deliveries } = recordDeliveries(test.queue, (delivery) => {
      if (delivery.deliveryCount !== 1) return;
      // Blocks every timer and socket of this process past the lease.
      const until = performance.now() + 700;
      while (performance.now() < until) {
        // busy
      }
    });
    await test.queue.start();
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    // The lease may have lapsed: its acknowledgement is suppressed (Redis
    // would still have taken it) and the message is delivered again.
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(deliveries.map((d) => d.deliveryCount)).toEqual([1, 2]);
    expect(warnings()).toEqual([
      expect.stringContaining('"reason":"lease_overdue"'),
    ]);
  });

  it('disconnects an owned socket when Redis rejects QUIT', async () => {
    const test = make();
    const { redis } = test.ctx;
    await redis.ping();
    vi.spyOn(redis, 'quit').mockRejectedValueOnce(new Error('QUIT rejected'));
    const disconnect = vi.spyOn(redis, 'disconnect');
    await test.close();
    expect(disconnect).toHaveBeenCalledOnce();
  });

  it('cannot revive an overdue lease when a successful heartbeat resumes before timers', async () => {
    const warnings = leaseWarnings();
    const test = make({ visibilityTimeoutMs: 360, workerConcurrency: 1 });
    const { redis } = test.ctx;
    await redis.script('LOAD', QUEUE_EXTEND.source);
    const evalsha = redis.evalsha.bind(redis) as (
      ...args: unknown[]
    ) => Promise<unknown>;
    let stalled = false;
    (redis as unknown as { evalsha: unknown }).evalsha = async (
      ...args: unknown[]
    ) => {
      const reply = await evalsha(...args);
      if (args[0] === QUEUE_EXTEND.sha && !stalled) {
        stalled = true;
        // Hold the reply past the original lease, but inside the renewed
        // one. Its continuation runs before any overdue timer gets a turn.
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 305);
      }
      return reply;
    };
    const signals: AbortSignal[] = [];
    test.queue.registerHandler(PREFIX, async (request) => {
      signals.push(request.signal);
      if (signals.length === 1) {
        await new Promise<void>((resolve) => {
          request.signal.addEventListener('abort', () => resolve(), {
            once: true,
          });
        });
      }
      return Response.json({ ok: true });
    });
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await test.queue.start();
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0,
      3000
    );
    expect(stalled).toBe(true);
    expect(signals.map((signal) => signal.aborted)).toEqual([true, false]);
    expect(warnings()).toEqual([
      expect.stringContaining('"reason":"lease_overdue"'),
    ]);
  });

  it('applies a delayed renewal reply only to its own claim when the message was claimed again meanwhile', async () => {
    const warnings = leaseWarnings();
    const test = make({ visibilityTimeoutMs: 6_000 });
    const { redis, keys } = test.ctx;
    // Hold the first renewal before it reaches Redis.
    const renewal = held();
    let renewalHeld = false;
    const evalsha = redis.evalsha.bind(redis) as (
      ...args: unknown[]
    ) => Promise<unknown>;
    (redis as unknown as { evalsha: unknown }).evalsha = async (
      ...args: unknown[]
    ) => {
      if (args[0] === QUEUE_EXTEND.sha && !renewalHeld) {
        renewalHeld = true;
        await renewal.released;
      }
      return evalsha(...args);
    };
    const first = held();
    const second = held();
    const signals: AbortSignal[] = [];
    let firstFinished = false;
    const handler = test.queue.createQueueHandler(PREFIX, async () => {
      // Both deliveries ignore cancellation.
      if (signals.length === 1) {
        await first.released;
        firstFinished = true;
      } else {
        await second.released;
      }
    });
    test.queue.registerHandler(PREFIX, async (request) => {
      signals.push(request.signal);
      return handler(request);
    });
    await test.queue.start();
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    const id = messageId!;
    await until(
      () => signals.length,
      (n) => n === 1
    );
    // The renewal snapshot holds the first claim only.
    await until(
      () => renewalHeld,
      (v) => v
    );
    // The first lease lapses in Redis; this same process claims it again.
    await redis.zadd(keys.queueInflight(), 'XX', 0, id);
    await until(
      () => signals.length,
      (n) => n === 2
    );
    expect(await storedMessage(test, id)).toMatchObject({ deliveries: '2' });
    // Now the stale renewal reaches Redis: it names the first claim lost.
    renewal.release();
    await until(
      () => signals[0]!.aborted,
      (v) => v
    );
    expect(signals[1]!.aborted).toBe(false);
    expect(warnings()).toEqual([
      expect.stringContaining('"reason":"lease_lost"'),
    ]);
    // The first handler ends late: its outcome changes nothing.
    first.release();
    await until(
      () => firstFinished,
      (v) => v
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(await storedMessage(test, id)).toMatchObject({
      state: 'inflight',
      deliveries: '2',
    });
    second.release();
    await until(
      () => storedMessage(test, id),
      (m) => Object.keys(m).length === 0
    );
    expect(signals).toHaveLength(2);
  });

  it('closes once for concurrent callers, giving back a delivery that ignores cancellation at the drain deadline', async () => {
    const keyPrefix = uniquePrefix('lease');
    const a = make({
      keyPrefix,
      visibilityTimeoutMs: 1_000,
      drainTimeoutMs: 300,
    });
    const ignored = held();
    let finished = false;
    const byA = recordDeliveries(a.queue, async () => {
      await ignored.released;
      finished = true;
    });
    await a.queue.start();
    const { messageId } = await a.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    await until(
      () => byA.deliveries.length,
      (n) => n === 1
    );
    const startedAt = performance.now();
    const closing = [a.queue.close(), a.queue.close()];
    expect(closing[0]).toBe(closing[1]);
    await Promise.all(closing);
    const elapsed = performance.now() - startedAt;
    // The drain, then at most the release (no visibility timeout needed).
    expect(elapsed).toBeGreaterThanOrEqual(290);
    expect(elapsed).toBeLessThan(300 + 1_000);
    expect(await a.queue.close()).toBeUndefined();
    expect(await storedMessage(a, messageId!)).toMatchObject({
      state: 'due',
      deliveries: '1',
      failures: '0',
    });
    // The handler that ignored cancellation ends later: nothing changes.
    ignored.release();
    await until(
      () => finished,
      (v) => v
    );
    const b = make({ keyPrefix });
    const byB = recordDeliveries(b.queue);
    await b.queue.start();
    await until(
      () => storedMessage(b, messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(byB.deliveries).toMatchObject([
      { messageId, attempt: 2, deliveryCount: 2 },
    ]);
  });
});

describe('queue idempotency keys (rule 20)', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  const step = (runId: string) => ({
    runId,
    stepId: 'step_1',
    stepName: 'step',
    runSpecVersion: SPEC9,
  });

  it('creates nothing for a key whose message waits out its delay, and keeps its schedule', async () => {
    const test = make();
    recordDeliveries(test.queue);
    const runId = newRunId();
    const key = `wait:wait_1:${Date.now()}:${Date.now()}`;
    const first = await test.queue.queue(
      QUEUE,
      { runId, runSpecVersion: SPEC9 },
      { idempotencyKey: key, delaySeconds: 60 }
    );
    const score = await test.ctx.redis.zscore(
      test.ctx.keys.queueDue(),
      first.messageId!
    );
    const again = await test.queue.queue(
      QUEUE,
      { runId, runSpecVersion: SPEC9 },
      { idempotencyKey: key }
    );
    expect(again.messageId).toBe(first.messageId);
    expect(
      await test.ctx.redis.zscore(test.ctx.keys.queueDue(), first.messageId!)
    ).toBe(score);
  });

  it('creates nothing for a key whose message is being delivered', async () => {
    const test = make();
    const gate = held();
    const { deliveries } = recordDeliveries(test.queue, () => gate.released);
    const runId = newRunId();
    const first = await test.queue.queue(QUEUE, step(runId), {
      idempotencyKey: 'step_1',
    });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    const again = await test.queue.queue(QUEUE, step(runId), {
      idempotencyKey: 'step_1',
    });
    expect(again.messageId).toBe(first.messageId);
    gate.release();
    await until(
      () => storedMessage(test, first.messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(deliveries).toHaveLength(1);
    // The key is free once its message is gone.
    const later = await test.queue.queue(QUEUE, step(runId), {
      idempotencyKey: 'step_1',
    });
    expect(later.messageId).not.toBe(first.messageId);
    await until(
      () => deliveries.length,
      (n) => n === 2
    );
  });

  it('keeps the attempts and schedule of a message in retry backoff', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue, () => {
      throw new Error('fails');
    });
    const runId = newRunId();
    const first = await test.queue.queue(QUEUE, step(runId), {
      idempotencyKey: 'step_1',
    });
    const backingOff = await until(
      () => storedMessage(test, first.messageId!),
      (m) => m.failures === '1' && m.state === 'due'
    );
    const score = await test.ctx.redis.zscore(
      test.ctx.keys.queueDue(),
      first.messageId!
    );
    const again = await test.queue.queue(QUEUE, step(runId), {
      idempotencyKey: 'step_1',
    });
    expect(again.messageId).toBe(first.messageId);
    expect(await storedMessage(test, first.messageId!)).toMatchObject({
      deliveries: backingOff.deliveries,
      failures: '1',
    });
    expect(
      await test.ctx.redis.zscore(test.ctx.keys.queueDue(), first.messageId!)
    ).toBe(score);
    expect(deliveries).toHaveLength(1);
  });

  it('creates nothing for a key whose message waits for its run gate', async () => {
    const test = make();
    const gate = held();
    const runId = newRunId();
    const { of } = recordDeliveries(test.queue, async () => {
      if (of(runId).length === 1) await gate.released;
    });
    await test.queue.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    const resume = {
      runId,
      runSpecVersion: SPEC9,
      hookInput: {
        token: 't',
        resumeId: 'r',
        hookId: 'h',
        payload: 1,
        payloadDigest: 'd',
      },
    };
    const first = await test.queue.queue(QUEUE, resume, {
      idempotencyKey: 'hook-r',
    });
    await until(
      () => storedMessage(test, first.messageId!),
      (m) => m.state === 'gated'
    );
    const again = await test.queue.queue(QUEUE, resume, {
      idempotencyKey: 'hook-r',
    });
    expect(again.messageId).toBe(first.messageId);
    gate.release();
    await until(
      () => of(runId).length,
      (n) => n === 2
    );
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(of(runId)).toHaveLength(2);
  });
});
