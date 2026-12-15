import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, it, vi } from 'vitest';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_HANDOFF,
  QUEUE_RELEASE,
  QUEUE_REPAIR,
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
  type TestQueue,
  until,
} from './queue-helpers.js';

const OTHER = '__other_wkf_workflow_';
const OTHER_QUEUE = '__other_wkf_workflow_test';
const FOREIGN = '__foreign_wkf_workflow_';
const open: TestQueue[] = [];
function make(...args: Parameters<typeof createTestQueue>) {
  const test = createTestQueue(...args);
  open.push(test);
  return test;
}

afterEach(async () => {
  await Promise.all(open.splice(0).map((test) => test.close()));
  vi.restoreAllMocks();
});

// Older writers know only the global due set. Give every row the same
// score, so a cursor based on score alone would skip the rest of a page.
async function backlog(test: TestQueue, count: number) {
  const { redis, keys } = test.ctx;
  const pipeline = redis.pipeline();
  for (let i = 0; i < count; i++) {
    const id = `foreign-${i}`;
    pipeline.hset(keys.queueMessage(id), {
      prefix: FOREIGN,
      queue: `${FOREIGN}test`,
      deliveries: 0,
      state: 'due',
      body: '{}',
      createdAt: 1,
    });
    pipeline.zadd(keys.queueDue(), 1, id);
  }
  const results = await pipeline.exec();
  expect(results?.every(([error]) => !error)).toBe(true);
}

it.each([199, 200, 10_000])(
  'serves both registered prefixes behind %i foreign messages without spinning',
  async (count) => {
    const pollIntervalMs = 80;
    const worker = make({ workerConcurrency: 1, pollIntervalMs });
    const { redis, keys } = worker.ctx;
    const producer = make({ keyPrefix: keys.prefix, skipWorkers: true });
    await backlog(worker, count);
    const first = await producer.queue.queue(QUEUE, { runId: newRunId() });
    const second = await producer.queue.queue(OTHER_QUEUE, {
      runId: newRunId(),
    });
    const a = recordDeliveries(worker.queue);
    const b = recordDeliveries(worker.queue, undefined, OTHER);
    await worker.queue.start();
    await until(
      () => redis.zcard(keys.queueDue()),
      (n) => n === count,
      2_000
    );
    await until(
      () => a.deliveries.length + b.deliveries.length,
      (n) => n === 2
    );
    expect(a.deliveries).toMatchObject([
      { messageId: first.messageId, attempt: 1 },
    ]);
    expect(b.deliveries).toMatchObject([
      { messageId: second.messageId, attempt: 1 },
    ]);
    await until(
      () => redis.zcard(keys.queueInflight()),
      (n) => n === 0
    );
    await until(
      () => redis.zcard(keys.queueDueByPrefix(FOREIGN)),
      (n) => n === count,
      5000
    );
    const calls = vi.spyOn(
      redis as unknown as { evalshaBuffer(sha: string): Promise<unknown> },
      'evalshaBuffer'
    );
    await delay(5 * pollIntervalMs);
    const claims = calls.mock.calls.filter(
      ([sha]) => sha === QUEUE_CLAIM.sha
    ).length;
    expect(claims).toBeGreaterThan(0);
    expect(claims).toBeLessThanOrEqual(7);
    expect(await redis.zcard(keys.queueDue())).toBe(count);
    expect(await redis.hget(keys.queueMessage('foreign-0'), 'deliveries')).toBe(
      '0'
    );
  }
);

it('takes turns with one slot even as the busy handler keeps enqueuing', async () => {
  const worker = make({ workerConcurrency: 1 });
  const producer = make({
    keyPrefix: worker.ctx.keys.prefix,
    skipWorkers: true,
  });
  const send = () => producer.queue.queue(QUEUE, { runId: newRunId() });
  await Promise.all(Array.from({ length: 20 }, send));
  const order: string[] = [];
  const gate = held();
  recordDeliveries(worker.queue, async () => {
    order.push(PREFIX);
    if (order.length === 1) await gate.released;
    if (order.length < 10) await send();
  });
  recordDeliveries(
    worker.queue,
    () => {
      order.push(OTHER);
    },
    OTHER
  );
  try {
    await worker.queue.start();
    await until(
      () => order.length,
      (n) => n === 1
    );
    await producer.queue.queue(OTHER_QUEUE, { runId: newRunId() });
    gate.release();
    await until(() => order.includes(OTHER), Boolean);
    expect(order.indexOf(OTHER)).toBe(1);
  } finally {
    gate.release();
  }
});

it('resumes tied legacy pages across restart and repairs later legacy sends without a wake', async () => {
  const producer = make({ skipWorkers: true });
  const { redis, keys } = producer.ctx;
  await backlog(producer, 2000);
  const worker = make({ keyPrefix: keys.prefix });
  recordDeliveries(worker.queue);
  await worker.queue.start();
  await until(() => redis.get(keys.queueRepairCursor()), Boolean);
  await worker.close();
  const cursor = await redis.get(keys.queueRepairCursor());
  expect(cursor).toBeTruthy();
  // Delete members between pages. A rank offset would now skip rows.
  const remove = await redis.zrange(keys.queueDueByPrefix(FOREIGN), 0, 99);
  await redis.zrem(keys.queueDue(), ...remove);
  await redis.zrem(keys.queueDueByPrefix(FOREIGN), ...remove);
  const next = make({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(next.queue);
  await next.queue.start();
  await until(
    () => redis.get(keys.queueRepairCursor()),
    (value) => value === null
  );
  expect(
    await redis.zrange(keys.queueDueByPrefix(FOREIGN), 0, -1, 'WITHSCORES')
  ).toEqual(await redis.zrange(keys.queueDue(), 0, -1, 'WITHSCORES'));
  // A legacy writer inserts directly after the initial pass.
  await redis.hset(keys.queueMessage('legacy'), {
    prefix: PREFIX,
    queue: QUEUE,
    state: 'due',
    deliveries: 0,
    createdAt: 1,
    body: '{}',
  });
  await redis.zadd(keys.queueDue(), 1, 'legacy');
  await until(
    () => deliveries.length,
    (n) => n === 1,
    4000
  );
  expect(deliveries[0]).toMatchObject({ messageId: 'legacy', attempt: 1 });
});

it('prunes stale and foreign references and respects a legacy reschedule in both directions', async () => {
  const producer = make({ skipWorkers: true });
  const { redis, keys } = producer.ctx;
  const worker = make({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  const index = keys.queueDueByPrefix(PREFIX);
  const early = (await producer.queue.queue(QUEUE, { runId: newRunId() }))
    .messageId!;
  const late = (
    await producer.queue.queue(
      QUEUE,
      { runId: newRunId() },
      { delaySeconds: 600 }
    )
  ).messageId!;
  const foreign = (
    await producer.queue.queue(OTHER_QUEUE, { runId: newRunId() })
  ).messageId!;
  const future = Date.now() + 60_000;
  await redis.zadd(keys.queueDue(), future, early, 1, late);
  await redis.zadd(index, 0, 'orphan', 0, foreign);
  await worker.queue.start();
  await until(
    () => deliveries.length,
    (n) => n === 1
  );
  expect(deliveries[0]?.messageId).toBe(late);
  expect(await redis.zrange(index, 0, -1, 'WITHSCORES')).toEqual([
    early,
    String(future),
  ]);
  expect(await redis.hget(keys.queueMessage(foreign), 'deliveries')).toBe('0');
  recordDeliveries(worker.queue, undefined, OTHER);
  await until(
    () => redis.exists(keys.queueMessage(foreign)),
    (n) => n === 0
  );
});

function run(test: TestQueue, script: LuaScript, ...args: (string | number)[]) {
  const { redis, keys } = test.ctx;
  return evalScript(redis, script, [], [keys.prefix, ...args]).then((reply) =>
    unwrapReply(script, reply)
  );
}

it('keeps the same due scores through gates, handoff, release, expiry, retry and ACK', async () => {
  const producer = make({ skipWorkers: true });
  const { keys, redis } = producer.ctx;
  const index = keys.queueDueByPrefix(PREFIX);
  const due = async (...ids: string[]) => {
    const canonical = await redis.zrange(keys.queueDue(), 0, -1, 'WITHSCORES');
    expect(await redis.zrange(index, 0, -1, 'WITHSCORES')).toEqual(canonical);
    expect(canonical.filter((_, i) => i % 2 === 0).sort()).toEqual(ids.sort());
  };
  const message = { runId: newRunId(), runSpecVersion: SPEC9 };
  const owner = (await producer.queue.queue(QUEUE, message)).messageId!;
  const claim = (token: string) =>
    run(producer, QUEUE_CLAIM, 2, 60000, 200, token, '0', PREFIX);
  await due(owner);
  await claim('one');
  await due();
  const waiter = (
    await producer.queue.queue(QUEUE, { ...message, recovery: true })
  ).messageId!;
  await claim('blocked');
  expect(await redis.hget(keys.queueMessage(waiter), 'state')).toBe('gated');
  await due();
  await run(producer, QUEUE_HANDOFF, owner, 'one:1');
  await due(owner);
  await claim('two');
  await run(producer, QUEUE_RELEASE, owner, 'two:1');
  await due(owner);
  // A rolled-back global consumer still sees the released message.
  await redis.del(index);
  await run(producer, QUEUE_CLAIM, 1, 60000, 200, 'all', '1');
  await redis.zadd(keys.queueInflight(), 'XX', 0, owner);
  await run(producer, QUEUE_CLAIM, 0, 60000, 200, 'maintenance', '0');
  await due(owner);
  await claim('three');
  await run(producer, QUEUE_REQUEUE, owner, 'three:1', 60000, 'failures', '0');
  await due(owner, waiter);
  await claim('four');
  await run(producer, QUEUE_ACK, waiter, 'four:1', '0', 32, 60000);
  await due(owner);
  // An old scan must not undo the requeue or resurrect the ACK.
  await run(producer, QUEUE_REPAIR, '0', '0', owner, 1, waiter, 1);
  await due(owner);
});

it('shares one lease authority with a concurrent unrestricted consumer', async () => {
  const worker = make({ skipWorkers: true });
  const peer = make({ keyPrefix: worker.ctx.keys.prefix, skipWorkers: true });
  const { redis, keys } = worker.ctx;
  const sent = await Promise.all(
    Array.from({ length: 32 }, () =>
      worker.queue.queue(QUEUE, { runId: newRunId() })
    )
  );
  const replies = await Promise.all([
    run(worker, QUEUE_CLAIM, 16, 60000, 200, 'restricted', '0', PREFIX),
    run(peer, QUEUE_CLAIM, 16, 60000, 200, 'all', '1'),
  ]);
  const rows = replies.flatMap((r) => r.slice(1)) as string[][];
  expect(rows.map((row) => row[0]).sort()).toEqual(
    sent.map((s) => s.messageId).sort()
  );
  expect(await redis.zcard(keys.queueInflight())).toBe(32);
  expect(await redis.zcard(keys.queueDue())).toBe(0);
  expect(await redis.zcard(keys.queueDueByPrefix(PREFIX))).toBe(0);
});
