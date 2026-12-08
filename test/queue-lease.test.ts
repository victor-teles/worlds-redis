import { afterEach, describe, expect, it } from 'vitest';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_HANDOFF,
  QUEUE_REQUEUE,
} from '../src/lua/queue.js';
import { evalScript, evalScriptBuffer, unwrapReply } from '../src/redis.js';
import { newRunId, uniquePrefix } from './helpers.js';
import {
  createTestQueue,
  held,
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
  async function claimAndDie(test: TestQueue, visibilityMs: number) {
    const reply = unwrapReply(
      QUEUE_CLAIM,
      await evalScriptBuffer(
        test.ctx.redis,
        QUEUE_CLAIM,
        [],
        [test.ctx.keys.prefix, 10, visibilityMs, 100, 'dead', '1']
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

  it('renews the lease of a delivery that outlives the visibility timeout, and delivers it once', async () => {
    const keyPrefix = uniquePrefix('lease');
    const a = make({ keyPrefix, visibilityTimeoutMs: 300 });
    const b = make({ keyPrefix, visibilityTimeoutMs: 300 });
    const byA = recordDeliveries(
      a.queue,
      () => new Promise((resolve) => setTimeout(resolve, 1_500))
    );
    const byB = recordDeliveries(
      b.queue,
      () => new Promise((resolve) => setTimeout(resolve, 1_500))
    );
    await Promise.all([a.queue.start(), b.queue.start()]);
    const { messageId } = await a.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => storedMessage(a, messageId!),
      (m) => Object.keys(m).length === 0,
      5_000
    );
    expect(byA.deliveries.length + byB.deliveries.length).toBe(1);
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
