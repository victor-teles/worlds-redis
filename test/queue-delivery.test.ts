import { afterEach, describe, expect, it } from 'vitest';
import { newRunId } from './helpers.js';
import {
  createTestQueue,
  type Delivery,
  QUEUE,
  recordDeliveries,
  SPEC9,
  storedMessage,
  type TestQueue,
  until,
} from './queue-helpers.js';

/**
 * Delivery to an in-process handler (`registerHandler`): meta, delays,
 * retries, the handler-result table (rule 17) and deferred consuming
 * (rule 21).
 */
describe('queue delivery (in-process handler)', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  it('delivers a message once with a first delivery meta', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue);
    const before = Date.now();
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
    });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    expect(deliveries[0]).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 1,
      queueName: QUEUE,
    });
    expect(deliveries[0]!.createdAt!.getTime()).toBeGreaterThanOrEqual(
      before - 1_000
    );
    // Not a gated message: no invocation start.
    expect(deliveries[0]!.invocationStartedAt).toBeUndefined();
    // Acknowledged: the message and its index entries are gone.
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0
    );
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(deliveries).toHaveLength(1);
  });

  it('honours delaySeconds', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue);
    const sentAt = Date.now();
    await test.queue.queue(QUEUE, { runId: newRunId() }, { delaySeconds: 1 });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    expect(Date.now() - sentAt).toBeGreaterThanOrEqual(950);
  });

  it('retries the same message after the handler throws', async () => {
    const test = make();
    let calls = 0;
    const { deliveries } = recordDeliveries(test.queue, () => {
      calls++;
      if (calls === 1) throw new Error('first delivery fails');
    });
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
    });
    await until(
      () => deliveries.length,
      (n) => n === 2,
      15_000
    );
    const [first, retry] = deliveries;
    expect(retry!.messageId).toBe(messageId);
    expect(retry!.createdAt).toEqual(first!.createdAt);
    expect(first).toMatchObject({ attempt: 1, deliveryCount: 1 });
    expect(retry).toMatchObject({ attempt: 2, deliveryCount: 2 });
  }, 20_000);

  it('redelivers after { timeoutSeconds: n > 0 }, counted as an attempt', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue, (d) =>
      d.deliveryCount === 1 ? { timeoutSeconds: 1 } : undefined
    );
    const runId = newRunId();
    const { messageId } = await test.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    await until(
      () => deliveries.length,
      (n) => n === 2
    );
    expect(deliveries.map((d) => [d.attempt, d.deliveryCount])).toEqual([
      [1, 1],
      [2, 2],
    ]);
    expect(deliveries[1]!.messageId).toBe(messageId);
  });

  it('hands a spec 9 message off at once on { timeoutSeconds: 0 }, not counted', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue, (d) =>
      d.deliveryCount! <= 2 ? { timeoutSeconds: 0 } : undefined
    );
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    await until(
      () => deliveries.length,
      (n) => n === 3
    );
    expect(deliveries.map((d) => [d.attempt, d.deliveryCount])).toEqual([
      [1, 1],
      [1, 2],
      [1, 3],
    ]);
    expect(new Set(deliveries.map((d) => d.messageId))).toEqual(
      new Set([messageId])
    );
    // Each handoff is a fresh invocation of the run's gate.
    expect(deliveries[1]!.invocationStartedAt).toBeGreaterThanOrEqual(
      deliveries[0]!.invocationStartedAt!
    );
  });

  it('hands a spec 9 step message off too, but continues a spec 8 message counted', async () => {
    const test = make();
    const runId = newRunId();
    const { of } = recordDeliveries(test.queue, (d) =>
      d.deliveryCount === 1 ? { timeoutSeconds: 0 } : undefined
    );
    await test.queue.queue(QUEUE, {
      runId,
      stepId: 'step_1',
      runSpecVersion: SPEC9,
    });
    const spec8RunId = newRunId();
    await test.queue.queue(QUEUE, { runId: spec8RunId, runSpecVersion: 8 });
    await until(
      () => of(runId).length + of(spec8RunId).length,
      (n) => n === 4
    );
    expect(of(runId).map((d) => [d.attempt, d.deliveryCount])).toEqual([
      [1, 1],
      [1, 2],
    ]);
    expect(of(spec8RunId).map((d) => [d.attempt, d.deliveryCount])).toEqual([
      [1, 1],
      [2, 2],
    ]);
  });

  it('never treats a non-finite timeoutSeconds as a handoff', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue, () => ({
      timeoutSeconds: Number.POSITIVE_INFINITY,
    }));
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    const due = await until(
      () => test.ctx.redis.zscore(test.ctx.keys.queueDue(), messageId!),
      (score) => score !== null
    );
    // A counted redelivery far out, not an immediate handoff.
    expect(Number(due) - Date.now()).toBeGreaterThan(800_000);
    const stored = await storedMessage(test, messageId!);
    expect(stored).toMatchObject({ handoffs: '0', deliveries: '1' });
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(deliveries).toHaveLength(1);
  });

  it('defers consuming while no target is resolvable, without failing the send (rule 21)', async () => {
    const test = make({ pollIntervalMs: 30_000 });
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
    });
    // The consumer started lazily, but has nowhere to deliver.
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(await storedMessage(test, messageId!)).toMatchObject({
      deliveries: '0',
      state: 'due',
    });
    const deliveries: Delivery[] = [];
    test.queue.registerHandler(
      '__wkf_workflow_',
      test.queue.createQueueHandler('__wkf_workflow_', async (body, meta) => {
        deliveries.push({ body: body as Record<string, unknown>, ...meta });
      })
    );
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    expect(deliveries[0]).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 1,
    });
  });

  it('never starts a producer-only worker even with a registered handler', async () => {
    const producer = make({ skipWorkers: true });
    const { redis, keys } = producer.ctx;
    const { deliveries } = recordDeliveries(producer.queue);
    await producer.queue.start();
    const sent = await producer.queue.queue(QUEUE, { runId: newRunId() });
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(deliveries).toHaveLength(0);
    expect(await redis.pubsub('NUMSUB', keys.wakeQueueChannel())).toEqual([
      keys.wakeQueueChannel(),
      0,
    ]);
    expect(await storedMessage(producer, sent.messageId!)).toMatchObject({
      state: 'due',
      deliveries: '0',
    });
    const consumer = make({ keyPrefix: keys.prefix });
    const other = recordDeliveries(consumer.queue);
    await consumer.queue.start();
    await until(
      () => other.deliveries.length,
      (n) => n === 1
    );
    expect(other.deliveries[0]?.messageId).toBe(sent.messageId);
  });

  it('claims only the prefixes it can deliver', async () => {
    const test = make();
    const { deliveries } = recordDeliveries(test.queue);
    const other = await test.queue.queue('__other_wkf_workflow_x', {
      runId: newRunId(),
    });
    await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(await storedMessage(test, other.messageId!)).toMatchObject({
      deliveries: '0',
      state: 'due',
    });
  });

  it('reports getDeploymentId and the loopback auth mode', async () => {
    const test = make();
    expect(await test.queue.getDeploymentId()).toBe('redis');
    expect(test.queue.queueAuthMode).toBe('loopback');
    const pinned = make({ deploymentId: 'dpl_1' });
    expect(await pinned.queue.getDeploymentId()).toBe('dpl_1');
  });
});
