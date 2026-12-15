import { afterEach, describe, expect, it } from 'vitest';
import { newRunId, uniquePrefix } from './helpers.js';
import {
  createTestQueue,
  type Delivery,
  held,
  QUEUE,
  recordDeliveries,
  SPEC9,
  storedMessage,
  type TestQueue,
  until,
} from './queue-helpers.js';

const settle = (ms = 300) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * The run gate (rule 18) and coalescing (rule 19), ported from the cases of
 * world-postgres's `queue-spec9-delivery.test.ts` and `queue-http.test.ts`.
 */
describe('queue run gate', () => {
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };
  afterEach(async () => {
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  const wake = (
    test: TestQueue,
    runId: string,
    extra: Record<string, unknown> = {}
  ) => test.queue.queue(QUEUE, { runId, runSpecVersion: SPEC9, ...extra });

  const gateKeys = async (test: TestQueue, runId: string) =>
    test.ctx.redis.exists(
      test.ctx.keys.queueGate(`__wkf_workflow_${runId}`),
      test.ctx.keys.queueGateWaiting(`__wkf_workflow_${runId}`)
    );

  it('covers three wakes queued behind a held delivery with one re-run', async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    const { of } = recordDeliveries(test.queue, async () => {
      if (of(runId).length === 1) await gate.released;
    });
    const { messageId } = await wake(test, runId);
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    const wakes = await Promise.all([
      wake(test, runId),
      wake(test, runId),
      wake(test, runId),
    ]);
    // A wake for another run is not this run's to cover.
    const otherRunId = newRunId();
    await wake(test, otherRunId);
    await until(
      () => of(otherRunId).length,
      (n) => n === 1
    );
    // One pending message remains off the due indexes until coverage.
    await until(
      () =>
        test.ctx.redis.hget(
          test.ctx.keys.queueGate(`__wkf_workflow_${runId}`),
          'pending'
        ),
      (n) => n === '3'
    );
    const stored = await Promise.all(
      wakes.map((w) => storedMessage(test, w.messageId!))
    );
    expect(stored.filter((m) => m.state === 'pending')).toHaveLength(1);
    expect(stored.filter((m) => Object.keys(m).length === 0)).toHaveLength(2);
    expect(of(runId)).toHaveLength(1);
    gate.release();

    await until(
      () => of(runId).length,
      (n) => n === 2
    );
    await until(
      () => gateKeys(test, runId),
      (n) => n === 0
    );
    await settle();
    const [first, rerun] = of(runId);
    expect(of(runId)).toHaveLength(2);
    expect(rerun!.messageId).toBe(messageId);
    expect(first).toMatchObject({ attempt: 1, deliveryCount: 1 });
    expect(rerun).toMatchObject({ attempt: 1, deliveryCount: 2 });
    expect(first!.invocationStartedAt).toBeDefined();
    expect(rerun!.invocationStartedAt).toBe(first!.invocationStartedAt);
    expect(await storedMessage(test, messageId!)).toEqual({});
    for (const wake of wakes)
      expect(await storedMessage(test, wake.messageId!)).toEqual({});
  });

  it('hands the message off once a hold used up its 32 re-runs, so the pending wake is still covered', async () => {
    const test = make();
    const runId = newRunId();
    const { of } = recordDeliveries(test.queue, async () => {
      if (of(runId).length > 33) return;
      // A wake arrives during every call: each acknowledgment finds one.
      const sent = await wake(test, runId);
      await until(
        () => storedMessage(test, sent.messageId!),
        (m) => m.state === 'pending'
      );
    });
    const { messageId } = await wake(test, runId);
    await until(
      () => of(runId).length,
      (n) => n === 34,
      20_000
    );
    await until(
      () => gateKeys(test, runId),
      (n) => n === 0
    );
    const calls = of(runId);
    expect(new Set(calls.map((d) => d.messageId))).toEqual(
      new Set([messageId])
    );
    // One delivery, its 32 re-runs, then the handoff's continuation.
    expect(calls.map((d) => d.deliveryCount)).toEqual(
      Array.from({ length: 34 }, (_, i) => i + 1)
    );
    expect(calls.every((d) => d.attempt === 1)).toBe(true);
    expect(
      new Set(calls.slice(0, 33).map((d) => d.invocationStartedAt)).size
    ).toBe(1);
    await settle();
    expect(of(runId)).toHaveLength(34);
  }, 30_000);

  it("delivers an absorbed hook wake's resume timing on the re-run, never the first run's own", async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    const { of } = recordDeliveries(test.queue, async () => {
      if (of(runId).length === 1) await gate.released;
    });
    const ownTiming = { resumeRequestedAtMs: 1, queuePublishRequestedAtMs: 2 };
    await wake(test, runId, {
      hookResumeTiming: ownTiming,
      wakeEventId: 'evnt_own',
    });
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    await wake(test, runId);
    const absorbedTiming = {
      resumeRequestedAtMs: 10,
      queuePublishRequestedAtMs: 20,
    };
    const traceCarrier = { traceparent: '00-abc-def-01' };
    await wake(test, runId, {
      hookResumeTiming: absorbedTiming,
      traceCarrier,
      wakeEventId: 'evnt_absorbed',
    });
    await until(
      () =>
        test.ctx.redis.hget(
          test.ctx.keys.queueGate(`__wkf_workflow_${runId}`),
          'pending'
        ),
      (n) => n === '2'
    );
    gate.release();
    await until(
      () => of(runId).length,
      (n) => n === 2
    );
    const [first, rerun] = of(runId);
    expect(first!.body.hookResumeTiming).toEqual(ownTiming);
    expect(rerun!.body).toEqual({
      runId,
      runSpecVersion: SPEC9,
      hookResumeTiming: absorbedTiming,
      traceCarrier,
      wakeEventId: 'evnt_absorbed',
    });

    // A re-run that absorbs no timed wake carries no timing at all.
    const secondRunId = newRunId();
    const secondGate = held();
    const second = recordDeliveries(test.queue, async () => {
      if (second.of(secondRunId).length === 1) await secondGate.released;
    });
    await wake(test, secondRunId, {
      hookResumeTiming: ownTiming,
      wakeEventId: 'evnt_own',
    });
    await until(
      () => second.of(secondRunId).length,
      (n) => n === 1
    );
    const plain = await wake(test, secondRunId);
    await until(
      () => storedMessage(test, plain.messageId!),
      (m) => m.state === 'pending'
    );
    secondGate.release();
    await until(
      () => second.of(secondRunId).length,
      (n) => n === 2
    );
    expect(second.of(secondRunId)[1]!.body).toEqual({
      runId: secondRunId,
      runSpecVersion: SPEC9,
    });
  });

  it("passes an absorbed hook wake's timing on when the re-run hands off", async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    const { of } = recordDeliveries(test.queue, async () => {
      const n = of(runId).length;
      if (n === 1) await gate.released;
      if (n === 2) return { timeoutSeconds: 0 };
    });
    const { messageId } = await wake(test, runId);
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    const absorbedTiming = {
      resumeRequestedAtMs: 10,
      queuePublishRequestedAtMs: 20,
    };
    const timed = await wake(test, runId, { hookResumeTiming: absorbedTiming });
    await until(
      () => storedMessage(test, timed.messageId!),
      (m) => m.state === 'pending'
    );
    gate.release();
    await until(
      () => of(runId).length,
      (n) => n === 3
    );
    const [, rerun, continuation] = of(runId);
    expect(rerun!.body.hookResumeTiming).toEqual(absorbedTiming);
    expect(continuation).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 3,
    });
    expect(continuation!.body.hookResumeTiming).toEqual(absorbedTiming);
  });

  it('delivers a handoff before the messages waiting for the gate, and covers the wakes with it', async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    let handedOff = false;
    const { of } = recordDeliveries(test.queue, async () => {
      if (!handedOff) {
        handedOff = true;
        await gate.released;
        return { timeoutSeconds: 0 };
      }
    });
    const { messageId } = await wake(test, runId);
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    const queued = await wake(test, runId, { marker: 'queued' });
    const start = await test.queue.queue(QUEUE, {
      runId,
      runInput: {
        specVersion: SPEC9,
        input: new Uint8Array([1]),
        deploymentId: 'redis',
        workflowName: 'start',
      },
    });
    await until(
      () => storedMessage(test, start.messageId!),
      (m) => m.state === 'gated'
    );
    gate.release();
    await until(
      () => of(runId).length,
      (n) => n === 3
    );
    await settle();
    const [, continuation, started] = of(runId);
    // The continuation first, not the messages that queued behind it.
    expect(continuation).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 2,
    });
    // The coalesced wake is covered by the continuation; the start
    // message waits and gets its own delivery.
    expect(of(runId).some((d) => d.messageId === queued.messageId)).toBe(false);
    expect(started).toMatchObject({
      messageId: start.messageId,
      attempt: 1,
      deliveryCount: 1,
    });
    expect(started!.body.runInput).toMatchObject({
      input: new Uint8Array([1]),
    });
    expect(of(runId)).toHaveLength(3);
  });

  it('makes a start message, a legacy hook resume and a wakeUp wait for the gate, each delivered with its own messageId', async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    const { of } = recordDeliveries(test.queue, async () => {
      if (of(runId).length === 1) await gate.released;
    });
    await wake(test, runId);
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    const waiting = [
      await test.queue.queue(QUEUE, {
        runId,
        runInput: {
          specVersion: SPEC9,
          input: [],
          deploymentId: 'redis',
          workflowName: 'start',
        },
      }),
      await wake(test, runId, {
        hookInput: {
          token: 'tok',
          resumeId: 'res_1',
          hookId: 'hook_1',
          payload: 'x',
          payloadDigest: 'digest',
        },
      }),
      await wake(test, runId, { completeWaits: ['wait_1'] }),
    ];
    await until(
      () =>
        test.ctx.redis.llen(
          test.ctx.keys.queueGateWaiting(`__wkf_workflow_${runId}`)
        ),
      (n) => n === 3
    );
    expect(of(runId)).toHaveLength(1);
    gate.release();
    await until(
      () => of(runId).length,
      (n) => n === 4
    );
    // Delivered one at a time, in the order they queued.
    expect(
      of(runId)
        .slice(1)
        .map((d) => d.messageId)
    ).toEqual(waiting.map((w) => w.messageId));
    for (const delivery of of(runId).slice(1)) {
      expect(delivery).toMatchObject({ attempt: 1, deliveryCount: 1 });
    }
    await until(
      () => gateKeys(test, runId),
      (n) => n === 0
    );
  });

  it('never gates a step message, a spec 8 message, an unstamped message or an intermediate wait hop', async () => {
    const test = make();
    const runId = newRunId();
    const gate = held();
    const { of } = recordDeliveries(test.queue, async (delivery) => {
      if (delivery.body.marker === 'holder') await gate.released;
    });
    await wake(test, runId, { marker: 'holder' });
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    await test.queue.queue(QUEUE, {
      runId,
      stepId: 'step_1',
      stepName: 'step',
      runSpecVersion: SPEC9,
    });
    await test.queue.queue(QUEUE, { runId, runSpecVersion: 8 });
    await test.queue.queue(QUEUE, { runId });
    await wake(test, runId, {
      waitContinuation: {
        correlationId: 'wait_1',
        attempt: 0,
        resumeAtMs: Date.now() + 100_000_000,
        hopAtMs: Date.now(),
      },
    });
    // All four run beside the held orchestrator delivery.
    await until(
      () => of(runId).length,
      (n) => n === 5
    );
    gate.release();
  });

  it('releases the gate while a { timeoutSeconds: n > 0 } redelivery waits', async () => {
    const test = make();
    const runId = newRunId();
    const { of } = recordDeliveries(test.queue, (delivery) =>
      delivery.body.marker === 'defer' && delivery.deliveryCount === 1
        ? { timeoutSeconds: 2 }
        : undefined
    );
    const deferred = await wake(test, runId, { marker: 'defer' });
    await until(
      () => of(runId).length,
      (n) => n === 1
    );
    // A non-coalescible message is delivered while the first waits out its
    // delay: the gate is not held meanwhile.
    const next = await wake(test, runId, { completeWaits: ['w'] });
    await until(
      () => of(runId).length,
      (n) => n === 2
    );
    expect(of(runId)[1]!.messageId).toBe(next.messageId);
    await until(
      () => of(runId).length,
      (n) => n === 3,
      5_000
    );
    expect(of(runId)[2]).toMatchObject({
      messageId: deferred.messageId,
      attempt: 2,
      deliveryCount: 2,
    });
  });

  it('never runs two orchestrator deliveries of one run at once across two Worlds', async () => {
    // One slot each, so barriers, not scheduling luck, decide which World
    // holds what: A holds run X, B holds run Y, then B meets X's gate.
    const keyPrefix = uniquePrefix('gate');
    const a = createTestQueue({ keyPrefix, workerConcurrency: 1 });
    const b = createTestQueue({ keyPrefix, workerConcurrency: 1 });
    const [x, y, z] = [newRunId(), newRunId(), newRunId()] as const;
    const holdA = held();
    const holdB = held();
    const active = new Map<string, number>();
    const completed: string[] = [];
    let overlaps = 0;
    let finished = false;
    let late = 0;
    const consume = async (delivery: Delivery) => {
      if (finished) late++;
      const runId = delivery.body.runId as string;
      const now = (active.get(runId) ?? 0) + 1;
      active.set(runId, now);
      if (now > 1) overlaps++;
      try {
        if (delivery.body.hold === 'a') await holdA.released;
        else if (delivery.body.hold === 'b') await holdB.released;
        // A fixed yield keeps each delivery open across other claims.
        else await new Promise((resolve) => setTimeout(resolve, 5));
      } finally {
        active.set(runId, (active.get(runId) ?? 1) - 1);
        completed.push(delivery.messageId);
      }
    };
    const byA = recordDeliveries(a.queue, consume);
    const byB = recordDeliveries(b.queue, consume);
    const gateKey = (runId: string) =>
      a.ctx.keys.queueGate(`__wkf_workflow_${runId}`);
    const waitingKey = (runId: string) =>
      a.ctx.keys.queueGateWaiting(`__wkf_workflow_${runId}`);
    // Wait-completion messages cannot be coalesced: every one is delivered.
    const send = (
      via: TestQueue,
      runId: string,
      i: number,
      extra: Record<string, unknown> = {}
    ) =>
      via.queue.queue(QUEUE, {
        runId,
        runSpecVersion: SPEC9,
        completeWaits: [`${runId}-w${i}`],
        ...extra,
      });
    const sent: string[] = [];
    try {
      await a.queue.start();
      const x0 = await send(a, x, 0, { hold: 'a' });
      sent.push(x0.messageId!);
      await until(
        () => byA.of(x).length,
        (n) => n === 1
      );

      await b.queue.start();
      const y0 = await send(b, y, 0, { hold: 'b' });
      sent.push(y0.messageId!);
      await until(
        () => byB.of(y).length,
        (n) => n === 1
      );
      expect(byA.deliveries.map((d) => d.messageId)).toEqual([x0.messageId]);
      expect(byB.deliveries.map((d) => d.messageId)).toEqual([y0.messageId]);

      // Both slots are taken: the second X stays due until one frees.
      const x1 = await send(a, x, 1);
      sent.push(x1.messageId!);
      await settle(200);
      expect((await storedMessage(a, x1.messageId!)).state).toBe('due');

      // Only B frees: B claims X's second message and finds A's gate.
      holdB.release();
      await until(
        () => storedMessage(a, x1.messageId!),
        (m) => m.state === 'gated'
      );
      expect(await a.ctx.redis.hget(gateKey(x), 'owner')).toBe(x0.messageId);
      expect(await a.ctx.redis.lrange(waitingKey(x), 0, -1)).toEqual([
        x1.messageId,
      ]);
      expect(active.get(x)).toBe(1);
      expect(byA.deliveries).toHaveLength(1);
      expect(byB.deliveries).toHaveLength(1);

      // The other 57, each with its own wait name, across the three runs.
      const rest: Promise<{ messageId: string | null }>[] = [];
      for (let i = 0; i < 20; i++) {
        for (const runId of [x, y, z]) {
          if ((runId === x && i < 2) || (runId === y && i === 0)) continue;
          rest.push(send(rest.length % 2 === 0 ? a : b, runId, i));
        }
      }
      for (const { messageId } of await Promise.all(rest)) {
        sent.push(messageId!);
      }
      expect(new Set(sent).size).toBe(60);
      holdA.release();

      await until(
        () => completed.length,
        (n) => n >= 60,
        20_000
      );
      await until(
        async () => {
          const gates = await a.ctx.redis.exists(
            ...[x, y, z].flatMap((runId) => [gateKey(runId), waitingKey(runId)])
          );
          const stored = await Promise.all(
            sent.map((id) => storedMessage(a, id))
          );
          return gates + stored.filter((m) => Object.keys(m).length).length;
        },
        (n) => n === 0
      );
      finished = true;
    } finally {
      holdA.release();
      holdB.release();
      await Promise.all([a.close(), b.close()]);
    }

    // Every message once, one delivery of a run at a time, both Worlds.
    const delivered = [...byA.deliveries, ...byB.deliveries].map(
      (d) => d.messageId
    );
    expect(delivered).toHaveLength(60);
    expect(new Set(delivered)).toEqual(new Set(sent));
    expect(completed).toHaveLength(60);
    expect(overlaps).toBe(0);
    expect(late).toBe(0);
    expect([...active.values()].every((n) => n === 0)).toBe(true);
    expect(byA.deliveries[0]!.messageId).toBe(sent[0]);
    expect(byB.deliveries[0]!.messageId).toBe(sent[1]);
    for (const runId of [x, y, z]) {
      expect(byA.of(runId).length + byB.of(runId).length).toBe(20);
    }
  }, 30_000);
});
