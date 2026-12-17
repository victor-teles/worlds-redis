import { afterEach, expect, it } from 'vitest';
import {
  GATE_DRAIN_LIMIT,
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_RELEASE,
  QUEUE_REQUEUE,
} from '../src/lua/queue.js';
import { evalScript, type LuaScript, unwrapReply } from '../src/redis.js';
import { newRunId } from './helpers.js';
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

const open: TestQueue[] = [];
function make(...args: Parameters<typeof createTestQueue>) {
  const test = createTestQueue(...args);
  open.push(test);
  return test;
}

afterEach(async () => {
  await Promise.all(open.splice(0).map((test) => test.close()));
});

function run(test: TestQueue, script: LuaScript, ...args: (string | number)[]) {
  const { redis, keys } = test.ctx;
  return evalScript(redis, script, [], [keys.prefix, ...args]).then((reply) =>
    unwrapReply(script, reply)
  );
}

const claim = (test: TestQueue, token: string, max = 10) =>
  run(test, QUEUE_CLAIM, max, 60000, 200, token, '0', PREFIX);

const resume = {
  hookResumeTiming: { resumeRequestedAtMs: 10, queuePublishRequestedAtMs: 20 },
  traceCarrier: { traceparent: 'first' },
  wakeEventId: 'evnt_first',
};

it.each(['delay', 'failure'])(
  'keeps an independent wake through a %s without advancing the owner',
  async (mode) => {
    const test = make();
    const { redis, keys } = test.ctx;
    const runId = newRunId();
    const gate = keys.queueGate(PREFIX + runId);
    const payload = { runId, runSpecVersion: SPEC9 };
    const hold = held();
    const { deliveries } = recordDeliveries(test.queue, async (delivery) => {
      if (!delivery.body.completeWaits) return;
      await hold.released;
      if (mode === 'failure') throw new Error('retry me');
      return { timeoutSeconds: 60 };
    });
    try {
      const owner = (
        await test.queue.queue(QUEUE, { ...payload, completeWaits: ['wait_1'] })
      ).messageId!;
      await until(
        () => deliveries.length,
        (n) => n === 1
      );
      const first = (
        await test.queue.queue(QUEUE, payload, { idempotencyKey: 'pending' })
      ).messageId!;
      await until(
        () => redis.hget(gate, 'pending'),
        (n) => n === '1'
      );
      const timed = await test.queue.queue(QUEUE, { ...payload, ...resume });
      await until(
        () => redis.hget(gate, 'pending'),
        (n) => n === '2'
      );
      await test.queue.queue(QUEUE, {
        ...payload,
        ...resume,
        wakeEventId: 'evnt_later',
      });
      await until(
        () => redis.hget(gate, 'pending'),
        (n) => n === '3'
      );
      expect(await redis.zcard(keys.queueDue())).toBe(0);
      const releasedAt = Date.now();
      hold.release();
      await until(
        () => deliveries.length,
        (n) => n === 2,
        2000
      );
      expect(deliveries[1]).toMatchObject({
        messageId: first,
        attempt: 1,
        deliveryCount: 1,
      });
      expect(deliveries[1]!.body).toEqual({ ...payload, ...resume });
      await until(
        () => redis.exists(gate),
        (n) => n === 0
      );
      const due = await redis.zrange(keys.queueDue(), 0, -1, 'WITHSCORES');
      expect(due).toEqual([owner, expect.any(String)]);
      expect(
        await redis.zrange(keys.queueDueByPrefix(PREFIX), 0, -1, 'WITHSCORES')
      ).toEqual(due);
      expect(Number(due[1]) - releasedAt).toBeGreaterThanOrEqual(
        mode === 'failure' ? 4800 : 59800
      );
      expect(await storedMessage(test, owner)).toMatchObject({
        deliveries: '1',
        failures: mode === 'failure' ? '1' : '0',
      });
      expect(
        await redis.exists(
          keys.queueMessage(first),
          keys.queueMessage(timed.messageId!),
          keys.queueIdempotency('pending')
        )
      ).toBe(0);
    } finally {
      hold.release();
    }
  }
);

it('moves only the oldest live waiter when an owner releases a busy gate', async () => {
  const test = make({ skipWorkers: true });
  const { keys, redis } = test.ctx;
  const runId = newRunId();
  const payload = { runId, runSpecVersion: SPEC9 };
  const owner = (await test.queue.queue(QUEUE, payload)).messageId!;
  await claim(test, 'owner');
  const ids: string[] = [];
  for (let i = 0; i < 2 * GATE_DRAIN_LIMIT + 9; i++) {
    const sent = await test.queue.queue(QUEUE, {
      ...payload,
      completeWaits: [String(i)],
    });
    ids.push(sent.messageId!);
  }
  await claim(test, 'queue');
  const waiting = keys.queueGateWaiting(PREFIX + runId);
  expect(await redis.llen(waiting)).toBe(ids.length);
  await run(test, QUEUE_ACK, owner, 'owner:1', '1', 32, 60000);
  expect(await redis.zcard(keys.queueDue())).toBe(1);
  expect(await redis.lrange(waiting, 0, -1)).toEqual(ids.slice(1));
  expect(await redis.zrange(keys.queueGateDrains(), 0, -1)).toEqual([
    PREFIX + runId,
  ]);
  // New work arrives while the first successor is reserved. It joins the tail.
  const late = await test.queue.queue(QUEUE, {
    ...payload,
    completeWaits: ['late'],
  });
  ids.push(late.messageId!);
  for (let i = 0; i < 3; i++) {
    const token = `next${i}`;
    const result = await claim(test, token);
    expect(result).toHaveLength(2);
    expect((result[1] as string[]).slice(0, 2)).toEqual([ids[i], `${token}:1`]);
    await run(test, QUEUE_ACK, ids[i]!, `${token}:1`, '1', 32, 60000);
    expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([ids[i + 1]]);
    expect(await redis.llen(waiting)).toBe(ids.length - i - 2);
  }
  await test.close();
  // No new publish. A new consumer must discover the reserved head and
  // continue through every page, in order, even with many free slots.
  const next = make({ keyPrefix: keys.prefix, workerConcurrency: 20 });
  let active = 0;
  let peak = 0;
  const { deliveries } = recordDeliveries(next.queue, async () => {
    peak = Math.max(peak, ++active);
    await next.ctx.redis.ping();
    --active;
  });
  await next.queue.start();
  await until(
    () =>
      next.ctx.redis.exists(
        keys.queueGate(PREFIX + runId),
        waiting,
        keys.queueGateDrains(),
        keys.queueInflight(),
        keys.queueDue(),
        keys.queueDueByPrefix(PREFIX)
      ),
    (n) => n === 0
  );
  expect(peak).toBe(1);
  expect(deliveries.map((d) => d.messageId)).toEqual(ids.slice(3));
  expect(deliveries.map((d) => d.body.completeWaits)).toEqual(
    ids.slice(3).map((_, i) => [i === ids.length - 4 ? 'late' : String(i + 3)])
  );
  expect(
    await next.ctx.redis.exists(...ids.map((id) => keys.queueMessage(id)))
  ).toBe(0);
});

it('returns exactly one keyed wake on a non-rerun ACK, even after an immediate release', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const payload = { runId: newRunId(), runSpecVersion: SPEC9 };
  const owner = (await test.queue.queue(QUEUE, payload)).messageId!;
  await claim(test, 'holder');
  const send = () =>
    test.queue.queue(QUEUE, payload, { idempotencyKey: 'same' });
  const first = await send();
  await test.queue.queue(QUEUE, { ...payload, ...resume });
  await claim(test, 'fold');
  expect(await send()).toEqual(first);
  const gate = keys.queueGate(PREFIX + payload.runId);
  expect(await redis.hgetall(gate)).toMatchObject({
    owner,
    wake: first.messageId,
    pending: '2',
  });
  await run(test, QUEUE_RELEASE, owner, 'holder:1');
  expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([owner]);
  expect(await redis.hget(gate, 'wake')).toBe(first.messageId);
  await claim(test, 'new');
  expect(await run(test, QUEUE_ACK, owner, 'holder:1', '0', 32, 60000)).toEqual(
    ['lost']
  );
  expect(await run(test, QUEUE_ACK, owner, 'new:1', '0', 32, 60000)).toEqual([
    'acked',
  ]);
  expect(await redis.exists(gate, keys.queueMessage(owner))).toBe(0);
  expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([first.messageId]);
  expect(await redis.zrange(keys.queueDueByPrefix(PREFIX), 0, -1)).toEqual([
    first.messageId,
  ]);
  expect(await send()).toEqual(first);
  const worker = make({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  await worker.queue.start();
  await until(
    () => redis.exists(keys.queueMessage(first.messageId!)),
    (n) => n === 0
  );
  expect(deliveries).toMatchObject([
    { messageId: first.messageId, body: { ...payload, ...resume } },
  ]);
  expect((await send()).messageId).not.toBe(first.messageId);
});

it('recovers a legacy count as a stamped log read without copying the start input', async () => {
  const test = make({ skipWorkers: true });
  const { keys, redis } = test.ctx;
  const runId = newRunId();
  const start = {
    runId,
    runInput: {
      specVersion: 10,
      input: new Uint8Array([123]),
      deploymentId: 'redis',
      workflowName: 'start',
    },
  };
  const owner = (await test.queue.queue(QUEUE, start)).messageId!;
  await claim(test, 'legacy');
  await redis.hset(keys.queueGate(PREFIX + runId), {
    pending: '3',
    resume: JSON.stringify(resume),
  });
  await run(test, QUEUE_REQUEUE, owner, 'legacy:1', 60000, '', '0');
  const worker = make({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  await worker.queue.start();
  await until(
    () => deliveries.length,
    (n) => n === 1
  );
  expect(deliveries[0]!.body).toEqual({ runId, runSpecVersion: 10, ...resume });
  expect(deliveries[0]!.messageId).not.toBe(owner);
  expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([owner]);
  expect(await storedMessage(test, owner)).toMatchObject({
    deliveries: '1',
    state: 'due',
  });
});

it('bounds maintenance across stale heads and resumes after the releasing process exits', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const ids: string[] = [];
  const owners: string[] = [];
  const runs = Array.from({ length: GATE_DRAIN_LIMIT + 2 }, () => newRunId());
  for (const runId of runs) {
    owners.push(
      (await test.queue.queue(QUEUE, { runId, runSpecVersion: SPEC9 }))
        .messageId!
    );
  }
  const rows = (await claim(test, 'holders', runs.length)).slice(
    1
  ) as string[][];
  expect(rows.map((r) => r[0])).toEqual(owners);
  for (const runId of runs) {
    ids.push(
      (
        await test.queue.queue(QUEUE, {
          runId,
          runSpecVersion: SPEC9,
          recovery: true,
        })
      ).messageId!
    );
  }
  await claim(test, 'block');
  for (const [i, runId] of runs.entries()) {
    const wk = keys.queueGateWaiting(PREFIX + runId);
    await redis.lpush(wk, 'missing');
    await run(test, QUEUE_ACK, owners[i]!, rows[i]![1]!, '1', 32, 60000);
    expect(await redis.lrange(wk, 0, -1)).toEqual([ids[i]]);
  }
  expect(await redis.zcard(keys.queueDue())).toBe(0);
  expect(await redis.zcard(keys.queueGateDrains())).toBe(runs.length);
  // Maintenance can promote work without delivering it.
  await claim(test, 'maintenance', 0);
  expect(await redis.zcard(keys.queueDue())).toBe(GATE_DRAIN_LIMIT);
  expect(await redis.zcard(keys.queueGateDrains())).toBe(2);
  await test.close();
  const worker = make({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  await worker.queue.start();
  await until(
    () =>
      worker.ctx.redis.exists(
        keys.queueGateDrains(),
        keys.queueDue(),
        keys.queueInflight()
      ),
    (n) => n === 0
  );
  expect(deliveries.map((d) => d.messageId).sort()).toEqual(ids.sort());
});

it('yields to an older waiter when fresh wakes would keep a rerun chain alive', async () => {
  const test = make({ skipWorkers: true });
  const { keys, redis } = test.ctx;
  const message = { runId: newRunId(), runSpecVersion: SPEC9 };
  const owner = (await test.queue.queue(QUEUE, message)).messageId!;
  await claim(test, 'busy');
  const waiter = (
    await test.queue.queue(QUEUE, { ...message, completeWaits: ['old'] })
  ).messageId!;
  await test.queue.queue(QUEUE, message);
  await claim(test, 'first');
  const ack = () => run(test, QUEUE_ACK, owner, 'busy:1', '1', 32, 60000);
  expect((await ack())[0]).toBe('rerun');
  const signal = (await test.queue.queue(QUEUE, { ...message, ...resume }))
    .messageId!;
  await claim(test, 'second');
  expect((await ack())[0]).toBe('acked');
  const due = await redis.zrange(keys.queueDue(), 0, -1);
  expect(due.sort()).toEqual([waiter, signal].sort());
  const result = await claim(test, 'next');
  expect(result).toHaveLength(2);
  expect((result[1] as string[])[0]).toBe(waiter);
  expect(await redis.hget(keys.queueGate(PREFIX + message.runId), 'wake')).toBe(
    signal
  );
  expect(await run(test, QUEUE_ACK, waiter, 'next:1', '1', 32, 60000)).toEqual([
    'rerun',
    1,
    JSON.stringify(resume),
  ]);
});

it('requeues only the owner after a transport error and delivers its pending hook wake', async () => {
  const test = make();
  const { keys, redis } = test.ctx;
  const message = { runId: newRunId(), runSpecVersion: SPEC9 };
  const hold = held();
  const calls: string[] = [];
  test.queue.registerHandler(PREFIX, async (req) => {
    const body = (await req.json()) as { wakeEventId?: string };
    calls.push(body.wakeEventId ?? 'holder');
    if (!body.wakeEventId) {
      await hold.released;
      throw new Error('disconnected');
    }
    return Response.json({ ok: true });
  });
  try {
    const owner = (await test.queue.queue(QUEUE, message)).messageId!;
    await until(
      () => calls.length,
      (n) => n === 1
    );
    const wake = (await test.queue.queue(QUEUE, { ...message, ...resume }))
      .messageId!;
    await until(
      () => storedMessage(test, wake),
      (m) => m.state === 'pending'
    );
    hold.release();
    await until(
      () => redis.exists(keys.queueMessage(wake)),
      (n) => n === 0,
      2000
    );
    expect(calls).toEqual(['holder', 'evnt_first']);
    expect(await redis.zrange(keys.queueDue(), 0, -1)).toEqual([owner]);
    expect(await storedMessage(test, owner)).toMatchObject({
      state: 'due',
      failures: '1',
      deliveries: '1',
    });
  } finally {
    hold.release();
  }
});
