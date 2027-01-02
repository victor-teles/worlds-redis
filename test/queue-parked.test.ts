import {
  QUEUE_AUTH_REFUSED_CODE,
  QUEUE_AUTH_REFUSED_HEADER,
} from '@workflow/utils';
import {
  QUEUE_MIN_STEP_REDELIVERY_SPAN_MS,
  type QueuePrefix,
  type ValidQueueName,
} from '@workflow/world';
import { afterEach, expect, it, vi } from 'vitest';
import { UnknownWriteError } from '../src/errors.js';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_PARK,
  QUEUE_REDRIVE,
  QUEUE_RELEASE,
  QUEUE_REQUEUE,
  TARGET_HOLD_BASE_MS,
} from '../src/lua/queue.js';
import { encodeBody } from '../src/queue/delivery.js';
import {
  EXHAUSTED_STEP_RETRY_DELAY_MS,
  MAX_DELIVERY_ATTEMPTS,
} from '../src/queue/worker.js';
import { evalScript, type LuaScript, unwrapReply } from '../src/redis.js';
import { createTestRedis, newRunId, uniquePrefix } from './helpers.js';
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
import { disconnectDuring } from './redis-faults.js';

const OTHER = '__other_wkf_workflow_' as QueuePrefix;
const OTHER_QUEUE = '__other_wkf_workflow_queue-test' as ValidQueueName;

const open: TestQueue[] = [];
function make(...args: Parameters<typeof createTestQueue>) {
  const test = createTestQueue(...args);
  open.push(test);
  return test;
}
const cleanup: Array<() => Promise<unknown>> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  await Promise.all(open.splice(0).map((test) => test.close()));
  await Promise.all(cleanup.splice(0).map((close) => close()));
});

function run(test: TestQueue, script: LuaScript, ...args: (string | number)[]) {
  const { redis, keys } = test.ctx;
  return evalScript(redis, script, [], [keys.prefix, ...args]).then((reply) =>
    unwrapReply(script, reply)
  );
}

/** Claims due messages of `prefix` with lease token `token`; returns `[id, lease]` pairs. */
async function claim(
  test: TestQueue,
  token: string,
  prefix = PREFIX,
  visibilityMs = 60_000
) {
  const reply = await run(
    test,
    QUEUE_CLAIM,
    10,
    visibilityMs,
    200,
    token,
    '0',
    prefix
  );
  return (reply.slice(1) as unknown[][]).map(
    (row) => [String(row[0]), String(row[1])] as const
  );
}

/** QUEUE_PARK for a claimed message: an attempt-cap parking unless overridden. */
function park(
  test: TestQueue,
  id: string,
  lease: string,
  options: { floorMs?: number; fallbackMs?: number; hold?: string } = {}
) {
  return run(
    test,
    QUEUE_PARK,
    id,
    lease,
    'attempts_exhausted',
    'http_error',
    'failures',
    '0',
    options.hold ?? '',
    options.floorMs ?? 0,
    options.fallbackMs ?? 0
  );
}

async function redisNow(test: TestQueue): Promise<number> {
  const [seconds, micros] = await test.ctx.redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
}

/** A run record, so the message's run is known to exist. */
async function createRun(test: TestQueue, runId: string, status = 'running') {
  await test.ctx.redis.hset(test.ctx.keys.run(runId), 'status', status);
}

/** A spec 9 step's execution message, as the runtime sends it. */
function stepMessage(runId: string, stepId = 'step_01JSTEP000000000000000000') {
  return {
    runId,
    stepId,
    stepName: 'step//./src/workflows/add//add',
    runContext: { deploymentId: 'dpl_test', specVersion: SPEC9 },
  };
}

/** A spec 9 run's start message: its run may not exist yet. */
function startMessage(runId: string) {
  return {
    runId,
    runInput: {
      input: new Uint8Array([1]),
      deploymentId: 'dpl_test',
      workflowName: 'workflow//./src/workflows/add//add',
      specVersion: SPEC9,
    },
  };
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Everything a refused redrive must leave as it was. */
async function snapshot(test: TestQueue, id: string, idem?: string) {
  const { redis, keys } = test.ctx;
  return {
    message: await storedMessage(test, id),
    parked: await redis.zrange(keys.queueParked(), 0, -1),
    due: await redis.zscore(keys.queueDue(), id),
    dueByPrefix: await redis.zscore(keys.queueDueByPrefix(PREFIX), id),
    hold: await redis.hgetall(keys.queueTargetHold(PREFIX)),
    idem:
      idem === undefined ? null : await redis.get(keys.queueIdempotency(idem)),
  };
}

/** Enqueues a message, seeds its counters, then lets the worker claim it. */
async function enqueueSeeded(
  test: TestQueue,
  message: Parameters<TestQueue['queue']['queue']>[1],
  fields: Record<string, string | number>,
  opts: { idempotencyKey?: string; queueName?: ValidQueueName } = {}
) {
  const { messageId } = await test.queue.queue(
    opts.queueName ?? QUEUE,
    message,
    { delaySeconds: 1, idempotencyKey: opts.idempotencyKey }
  );
  await test.ctx.redis.hset(test.ctx.keys.queueMessage(messageId!), fields);
  return messageId!;
}

function failingWith500(test: TestQueue, prefix = PREFIX) {
  return recordDeliveries(
    test.queue,
    () => {
      throw new Error('step failed');
    },
    prefix
  );
}

it('parks a message at its attempt cap with its input, key and counters, and delivers the wake queued meanwhile', async () => {
  const test = make();
  const { redis, keys } = test.ctx;
  const runId = newRunId();
  const hold = held();
  const { deliveries } = recordDeliveries(test.queue, async (delivery) => {
    if (delivery.body.wakeEventId) return;
    await hold.released;
    throw new Error('step failed');
  });
  const owner = await enqueueSeeded(
    test,
    { runId, runSpecVersion: SPEC9, input: new Uint8Array([1, 2, 3]) },
    // One delivery left, and a first delivery long past the minimum span.
    { deliveries: MAX_DELIVERY_ATTEMPTS - 1, windowAt: 1 },
    { idempotencyKey: 'step:owner' }
  );
  await until(
    () => deliveries.length,
    (n) => n === 1
  );
  // A wake queued while the owner holds the gate waits as its pending wake.
  const wake = (
    await test.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
      wakeEventId: 'evnt_wake',
    })
  ).messageId!;
  await until(
    () => storedMessage(test, wake),
    (m) => m.state === 'pending'
  );
  hold.release();
  await until(
    () => storedMessage(test, owner),
    (m) => m.state === 'parked'
  );
  await until(
    () => deliveries.length,
    (n) => n === 2
  );
  expect(deliveries[1]!.body.wakeEventId).toBe('evnt_wake');

  const stored = await storedMessage(test, owner);
  expect(stored).toMatchObject({
    state: 'parked',
    parkedReason: 'attempts_exhausted',
    lastError: 'http_error',
    parkedGen: '1',
    deliveries: String(MAX_DELIVERY_ATTEMPTS),
    failures: '1',
    idem: 'step:owner',
  });
  expect(stored.lease).toBeUndefined();
  expect(
    await redis.hgetBuffer(keys.queueMessage(owner), 'body')
  ).toStrictEqual(
    encodeBody({
      runId,
      runSpecVersion: SPEC9,
      input: new Uint8Array([1, 2, 3]),
    })
  );
  expect(await redis.zscore(keys.queueDue(), owner)).toBeNull();
  expect(await redis.zscore(keys.queueDueByPrefix(PREFIX), owner)).toBeNull();
  expect(await redis.zscore(keys.queueInflight(), owner)).toBeNull();
  expect(await redis.zrange(keys.queueParked(), 0, -1)).toEqual([owner]);
  expect(await redis.exists(keys.queueGate(PREFIX + runId))).toBe(0);
  // The step key stays owned while parked, past any expiry.
  expect(await redis.get(keys.queueIdempotency('step:owner'))).toBe(owner);
  expect(await redis.pttl(keys.queueIdempotency('step:owner'))).toBe(-1);
  expect(await redis.pttl(keys.queueMessage(owner))).toBe(-1);
  const again = await test.queue.queue(
    QUEUE,
    { runId, runSpecVersion: SPEC9 },
    { idempotencyKey: 'step:owner' }
  );
  expect(again.messageId).toBe(owner);

  // A parked record is never claimed, even when put back on a due index.
  await redis.zadd(keys.queueDue(), 0, owner);
  await redis.zadd(keys.queueDueByPrefix(PREFIX), 0, owner);
  await until(
    () => redis.zscore(keys.queueDueByPrefix(PREFIX), owner),
    (score) => score === null
  );
  expect(await storedMessage(test, owner)).toMatchObject({
    state: 'parked',
    deliveries: String(MAX_DELIVERY_ATTEMPTS),
  });
  expect(deliveries).toHaveLength(2);

  const page = await test.queue.listParkedMessages();
  expect(page.total).toBe(1);
  expect(page.nextCursor).toBeUndefined();
  expect(page.messages).toEqual([
    expect.objectContaining({
      messageId: owner,
      queueName: QUEUE,
      queuePrefix: PREFIX,
      runId,
      reason: 'attempts_exhausted',
      lastError: 'http_error',
      generation: 1,
      attempts: MAX_DELIVERY_ATTEMPTS,
      failures: 1,
      redrives: 0,
    }),
  ]);
  const listed = JSON.stringify(page.messages);
  expect(listed).not.toContain('step:owner');
  expect(listed).not.toContain('"body"');
  expect(listed).not.toContain('input');
});

it('keeps a spec 9 message retrying until its minimum redelivery span passed, whatever the cap', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const so = (
    await test.queue.queue(QUEUE, { runId: newRunId(), runSpecVersion: SPEC9 })
  ).messageId!;
  const [[id, lease]] = (await claim(test, 'a')) as [readonly [string, string]];
  expect(id).toBe(so);
  const span = QUEUE_MIN_STEP_REDELIVERY_SPAN_MS;
  // First delivered almost a span ago: retried, not parked.
  await redis.hset(
    keys.queueMessage(so),
    'windowAt',
    (await redisNow(test)) - span + 60_000
  );
  expect(await park(test, so, lease, { floorMs: span })).toEqual([
    'requeued',
    '',
  ]);
  expect(await storedMessage(test, so)).toMatchObject({
    state: 'due',
    failures: '1',
    lastError: 'http_error',
  });
  expect(await redis.zcard(keys.queueParked())).toBe(0);

  const [[, lease2]] = (await claim(test, 'b')) as [readonly [string, string]];
  await redis.hset(
    keys.queueMessage(so),
    'windowAt',
    (await redisNow(test)) - span - 1
  );
  expect(await park(test, so, lease2, { floorMs: span })).toEqual([
    'parked',
    1,
    1,
    '',
  ]);
  expect(await storedMessage(test, so)).toMatchObject({
    state: 'parked',
    failures: '2',
    deliveries: '2',
  });
});

it('never lets a stale lease park, retry or touch a later holder', async () => {
  const test = make({ skipWorkers: true, visibilityTimeoutMs: 50 });
  const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
  const [[, stale]] = (await claim(test, 'old', PREFIX, 50)) as [
    readonly [string, string],
  ];
  await new Promise((resolve) => setTimeout(resolve, 80));
  // The lapsed lease returns to due; another consumer takes it.
  const [[, current]] = (await claim(test, 'new')) as [
    readonly [string, string],
  ];
  expect(current).not.toBe(stale);
  expect(await park(test, messageId!, stale)).toEqual(['lost']);
  expect(await storedMessage(test, messageId!)).toMatchObject({
    state: 'inflight',
    lease: current,
    deliveries: '2',
  });
  expect(await test.ctx.redis.zcard(test.ctx.keys.queueParked())).toBe(0);
});

it('redrives one parking once, under concurrent and repeated requests, and ignores stale generations', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const runId = newRunId();
  await createRun(test, runId);
  const id = (
    await test.queue.queue(
      QUEUE,
      { runId, runSpecVersion: SPEC9 },
      { idempotencyKey: 'step:redrive' }
    )
  ).messageId!;
  const [[, lease]] = (await claim(test, 'a')) as [readonly [string, string]];
  expect(await park(test, id, lease)).toEqual(['parked', 1, 1, '']);

  const statuses = await Promise.all(
    Array.from({ length: 8 }, () =>
      test.queue.redriveParkedMessage({ messageId: id, generation: 1 })
    )
  );
  expect(statuses.filter((s) => s.status === 'redriven')).toHaveLength(1);
  expect(statuses.filter((s) => s.status === 'already-redriven')).toHaveLength(
    7
  );
  expect(await storedMessage(test, id)).toMatchObject({
    state: 'due',
    redrives: '1',
    redrivenGen: '1',
    attemptBase: '1',
    deliveries: '1',
    failures: '1',
  });
  expect(await redis.zcard(keys.queueParked())).toBe(0);
  expect(await redis.zscore(keys.queueDueByPrefix(PREFIX), id)).not.toBeNull();

  // Parked again: the old generation cannot move the new parking.
  const [[, lease2]] = (await claim(test, 'b')) as [readonly [string, string]];
  expect(await park(test, id, lease2)).toEqual(['parked', 2, 1, '']);
  expect(
    await test.queue.redriveParkedMessage({ messageId: id, generation: 1 })
  ).toEqual({ status: 'stale' });
  expect(await storedMessage(test, id)).toMatchObject({ state: 'parked' });
  expect(
    await test.queue.redriveParkedMessage({ messageId: id, generation: 2 })
  ).toEqual({ status: 'redriven' });
  expect(await storedMessage(test, id)).toMatchObject({
    state: 'due',
    redrives: '2',
    attemptBase: '2',
  });
  expect(
    await test.queue.redriveParkedMessage({
      messageId: 'msg_01NOSUCHMESSAGE0000000000',
      generation: 1,
    })
  ).toEqual({ status: 'not-found' });
  await expect(
    test.queue.redriveParkedMessage({ messageId: 'x', generation: 1 })
  ).rejects.toThrow(TypeError);
  await expect(
    test.queue.redriveParkedMessage({ messageId: id, generation: 0 })
  ).rejects.toThrow(TypeError);
});

it('refuses a redrive for a missing run or a lost key before writing', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const runId = newRunId();
  const id = (
    await test.queue.queue(
      QUEUE,
      { runId, runSpecVersion: SPEC9 },
      { idempotencyKey: 'step:conflict' }
    )
  ).messageId!;
  const [[, lease]] = (await claim(test, 'a')) as [readonly [string, string]];
  await park(test, id, lease);
  const before = await storedMessage(test, id);
  expect(
    await test.queue.redriveParkedMessage({ messageId: id, generation: 1 })
  ).toEqual({ status: 'ineligible' });
  await createRun(test, runId);
  await redis.set(keys.queueIdempotency('step:conflict'), 'msg_OTHER');
  expect(
    await test.queue.redriveParkedMessage({ messageId: id, generation: 1 })
  ).toEqual({ status: 'conflict' });
  expect(await storedMessage(test, id)).toEqual(before);
  expect(await redis.zrange(keys.queueParked(), 0, -1)).toEqual([id]);
});

it('keeps parked work across a restart, and a lost redrive reply recovers the message exactly once', async () => {
  const keyPrefix = uniquePrefix('parked');
  const first = make({ keyPrefix });
  const { keys } = first.ctx;
  failingWith500(first);
  const runId = newRunId();
  await createRun(first, runId);
  const id = await enqueueSeeded(
    first,
    { runId },
    { deliveries: MAX_DELIVERY_ATTEMPTS - 1 },
    { idempotencyKey: 'once' }
  );
  await until(
    () => storedMessage(first, id),
    (m) => m.state === 'parked'
  );
  await first.close();

  const second = make({ keyPrefix });
  const finish = held();
  const { deliveries } = recordDeliveries(second.queue, () => finish.released);
  await second.queue.start();
  await new Promise((resolve) => setTimeout(resolve, 300));
  expect(deliveries).toHaveLength(0);
  const operator = make({ keyPrefix, skipWorkers: true });
  const [parked] = (await operator.queue.listParkedMessages()).messages;
  expect(parked).toMatchObject({ messageId: id, generation: 1 });

  const observer = createTestRedis();
  cleanup.push(() => observer.quit());
  await observer.script('LOAD', QUEUE_REDRIVE.source);
  await expect(
    disconnectDuring(
      operator.ctx.redis,
      () =>
        operator.queue.redriveParkedMessage({ messageId: id, generation: 1 }),
      async () =>
        (await observer.hget(keys.queueMessage(id), 'redrivenGen')) === '1'
    )
  ).rejects.toBeInstanceOf(UnknownWriteError);
  expect(
    await operator.queue.redriveParkedMessage({ messageId: id, generation: 1 })
  ).toEqual({ status: 'already-redriven' });
  await until(
    () => deliveries.length,
    (n) => n === 1
  );
  finish.release();
  await until(
    () => observer.exists(keys.queueMessage(id)),
    (n) => n === 0
  );
  expect(deliveries).toHaveLength(1);
  // Counted above every earlier delivery of the message.
  expect(deliveries[0]).toMatchObject({
    messageId: id,
    attempt: MAX_DELIVERY_ATTEMPTS + 1,
  });
  expect(await observer.exists(keys.queueIdempotency('once'))).toBe(0);
  expect(await observer.zcard(keys.queueParked())).toBe(0);
});

it('pauses a refusing target with one probe while healthy prefixes continue, then resumes it', async () => {
  const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  const test = make();
  const { redis, keys } = test.ctx;
  let healthy = false;
  const calls: string[] = [];
  const good = test.queue.createQueueHandler(PREFIX, async () => {});
  test.queue.registerHandler(PREFIX, async (req) => {
    calls.push(req.headers.get('x-vqs-message-id')!);
    if (healthy) return good(req);
    return Response.json(
      { code: QUEUE_AUTH_REFUSED_CODE },
      { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
    );
  });
  const other = recordDeliveries(test.queue, undefined, OTHER);

  // One refusal short of the bound: the next one parks it and pauses PREFIX.
  const firstRun = newRunId();
  await createRun(test, firstRun);
  const first = await enqueueSeeded(
    test,
    { runId: firstRun },
    { authRefusals: 4 }
  );
  await until(
    () => storedMessage(test, first),
    (m) => m.state === 'parked'
  );
  expect(await storedMessage(test, first)).toMatchObject({
    parkedReason: 'auth_refused',
    authRefusals: '5',
    deliveries: '0',
  });
  const hold = await redis.hgetall(keys.queueTargetHold(PREFIX));
  expect(hold).toMatchObject({ reason: 'auth_refused', level: '1' });
  expect(await redis.pttl(keys.queueTargetHold(PREFIX))).toBeGreaterThan(0);

  const waiting: string[] = [];
  for (let i = 0; i < 3; i++) {
    waiting.push(
      (await test.queue.queue(QUEUE, { runId: newRunId() })).messageId!
    );
  }
  for (let i = 0; i < 5; i++) {
    await test.queue.queue(OTHER_QUEUE, { runId: newRunId() });
  }
  await until(
    () => other.deliveries.length,
    (n) => n === 5
  );
  // Paused: discoverable as due, not delivered.
  for (const id of waiting) {
    expect(await storedMessage(test, id)).toMatchObject({
      state: 'due',
      deliveries: '0',
    });
  }
  expect(calls).toEqual([first]);

  healthy = true;
  await until(
    () => Promise.all(waiting.map((id) => redis.exists(keys.queueMessage(id)))),
    (exists) => exists.every((n) => n === 0),
    TARGET_HOLD_BASE_MS + 10_000
  );
  // One probe after the pause, then the rest.
  expect(calls.slice(1, 2).every((id) => waiting.includes(id))).toBe(true);
  expect(calls).toHaveLength(4);
  expect(await redis.exists(keys.queueTargetHold(PREFIX))).toBe(0);
  expect(await storedMessage(test, first)).toMatchObject({ state: 'parked' });

  expect(
    await test.queue.redriveParkedMessage({ messageId: first, generation: 1 })
  ).toEqual({ status: 'redriven' });
  await until(
    () => redis.exists(keys.queueMessage(first)),
    (n) => n === 0
  );

  const logged = JSON.stringify(errors.mock.calls);
  expect(logged).toContain('queue target paused');
  expect(logged).toContain('queue message parked');
  const key = await redis.get(keys.queueAuthKey());
  expect(logged).not.toContain(key!);
}, 30_000);

it('lists parked messages in pages, by queue prefix', async () => {
  const test = make({ skipWorkers: true });
  const ids: string[] = [];
  for (const queueName of [QUEUE, OTHER_QUEUE, QUEUE]) {
    ids.push(
      (await test.queue.queue(queueName, { runId: newRunId() })).messageId!
    );
  }
  for (const prefix of [PREFIX, OTHER]) {
    for (const [id, lease] of await claim(test, `t-${prefix}`, prefix)) {
      await park(test, id, lease);
    }
  }
  const seen: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await test.queue.listParkedMessages({ limit: 1, cursor });
    expect(page.total).toBe(3);
    seen.push(...page.messages.map((m) => m.messageId));
    cursor = page.nextCursor;
  } while (cursor);
  expect(seen).toEqual([...ids].sort());
  const others = await test.queue.listParkedMessages({ queuePrefix: OTHER });
  expect(others.messages.map((m) => m.messageId)).toEqual([ids[1]]);
  await expect(test.queue.listParkedMessages({ limit: 0 })).rejects.toThrow(
    TypeError
  );
  await expect(
    test.queue.listParkedMessages({ cursor: '(bad' })
  ).rejects.toThrow(TypeError);
});

it('redrives a step message of a live run, and refuses, writing nothing, one whose run is missing or finished', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const live = newRunId();
  await createRun(test, live);
  const cases: Record<string, { message: object; idem: string }> = {};
  const add = async (name: string, message: object, status?: string) => {
    if (status)
      await createRun(test, (message as { runId: string }).runId, status);
    cases[name] = { message, idem: `step:${name}` };
  };
  await add('missing', stepMessage(newRunId()));
  for (const status of ['completed', 'failed', 'cancelled']) {
    await add(status, stepMessage(newRunId()), status);
  }
  // A gated orchestration message and a start of a finished run.
  await add(
    'orchestration',
    { runId: newRunId(), runSpecVersion: SPEC9 },
    'cancelled'
  );
  await add('finishedStart', startMessage(newRunId()), 'completed');
  const ids: Record<string, string> = {};
  const step = (
    await test.queue.queue(QUEUE, stepMessage(live), {
      idempotencyKey: 'step:live',
    })
  ).messageId!;
  for (const [name, { message, idem }] of Object.entries(cases)) {
    ids[name] = (
      await test.queue.queue(QUEUE, message as never, { idempotencyKey: idem })
    ).messageId!;
  }
  for (const [id, lease] of await claim(test, 'a')) {
    expect((await park(test, id, lease))[0]).toBe('parked');
  }
  expect(await redis.zcard(keys.queueParked())).toBe(
    Object.keys(cases).length + 1
  );

  // A step message has no gate: its run is recorded on its own.
  const stored = await storedMessage(test, step);
  expect(stored.gate).toBeUndefined();
  expect(stored.runId).toBe(live);
  const listed = (await test.queue.listParkedMessages()).messages;
  expect(listed.find((m) => m.messageId === step)).toMatchObject({
    runId: live,
  });
  expect(listed.find((m) => m.messageId === ids.missing)).toMatchObject({
    runId: (cases.missing!.message as { runId: string }).runId,
  });

  // A pause the refused redrives must leave alone.
  await redis.hset(keys.queueTargetHold(PREFIX), {
    until: (await redisNow(test)) + 60_000,
    reason: 'auth_refused',
    level: 1,
  });
  for (const [name, { idem }] of Object.entries(cases)) {
    const before = await snapshot(test, ids[name]!, idem);
    expect(
      await test.queue.redriveParkedMessage({
        messageId: ids[name]!,
        generation: 1,
      }),
      name
    ).toEqual({ status: 'ineligible' });
    expect(await snapshot(test, ids[name]!, idem), name).toEqual(before);
  }

  expect(
    await test.queue.redriveParkedMessage({ messageId: step, generation: 1 })
  ).toEqual({ status: 'redriven' });
  expect(await storedMessage(test, step)).toMatchObject({
    state: 'due',
    redrives: '1',
    redrivenGen: '1',
  });
  expect(await redis.get(keys.queueIdempotency('step:live'))).toBe(step);
  // The operator's redrive ends the pause.
  expect(await redis.exists(keys.queueTargetHold(PREFIX))).toBe(0);
});

it('redrives a start before its run exists and a message without a run, and reads an older row from its body', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const startRun = newRunId();
  const oldStepRun = newRunId();
  const oldStartRun = newRunId();
  const start = (await test.queue.queue(QUEUE, startMessage(startRun) as never))
    .messageId!;
  const custom = (await test.queue.queue(QUEUE, { custom: 'job' } as never))
    .messageId!;
  const health = (
    await test.queue.queue(QUEUE, {
      __healthCheck: true,
      correlationId: 'c',
      runId: newRunId(),
    } as never)
  ).messageId!;
  const oldStep = (await test.queue.queue(QUEUE, stepMessage(oldStepRun)))
    .messageId!;
  const oldStart = (
    await test.queue.queue(QUEUE, startMessage(oldStartRun) as never)
  ).messageId!;
  for (const [id, lease] of await claim(test, 'a')) {
    expect((await park(test, id, lease))[0]).toBe('parked');
  }
  expect(await storedMessage(test, start)).toMatchObject({
    runId: startRun,
    start: '1',
  });
  expect((await storedMessage(test, custom)).runId).toBeUndefined();
  expect((await storedMessage(test, health)).runId).toBeUndefined();
  // Rows parked before the run was recorded on them.
  for (const id of [oldStep, oldStart]) {
    await redis.hdel(keys.queueMessage(id), 'runId', 'start');
  }

  for (const id of [start, custom, health, oldStart]) {
    expect(
      await test.queue.redriveParkedMessage({ messageId: id, generation: 1 })
    ).toEqual({ status: 'redriven' });
  }
  const before = await snapshot(test, oldStep);
  expect(
    await test.queue.redriveParkedMessage({ messageId: oldStep, generation: 1 })
  ).toEqual({ status: 'ineligible' });
  expect(await snapshot(test, oldStep)).toEqual(before);
  await createRun(test, oldStepRun);
  expect(
    await test.queue.redriveParkedMessage({ messageId: oldStep, generation: 1 })
  ).toEqual({ status: 'redriven' });
});

it('gives the probe of an ended pause only to a message it actually claims', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const runId = newRunId();
  const owner = (
    await test.queue.queue(QUEUE, { runId, runSpecVersion: SPEC9 })
  ).messageId!;
  expect((await claim(test, 'owner')).map(([id]) => id)).toEqual([owner]);
  // Behind the running owner: one coalesced wake and one waiting message.
  const wake = (
    await test.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
      wakeEventId: 'evnt_1',
    })
  ).messageId!;
  const waiter = (
    await test.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
      completeWaits: ['wait_1'],
    })
  ).messageId!;
  const hk = keys.queueTargetHold(PREFIX);
  await redis.hset(hk, {
    until: (await redisNow(test)) - 1,
    reason: 'auth_refused',
    level: 1,
    probe: '',
  });
  expect(await claim(test, 'blocked')).toEqual([]);
  expect((await storedMessage(test, wake)).state).toBe('pending');
  expect((await storedMessage(test, waiter)).state).toBe('gated');
  expect(await redis.hmget(hk, 'probe', 'probeLease')).toEqual(['', null]);

  const free = (await test.queue.queue(QUEUE, { runId: newRunId() }))
    .messageId!;
  const other = (await test.queue.queue(QUEUE, { runId: newRunId() }))
    .messageId!;
  expect(await claim(test, 'free')).toEqual([[free, 'free:1']]);
  expect(await redis.hmget(hk, 'probe', 'probeLease')).toEqual([
    free,
    'free:1',
  ]);
  expect((await storedMessage(test, other)).state).toBe('due');
});

it('keeps a pause that a late answer of an earlier delivery reaches, and ends it on the probe', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  const ids: string[] = [];
  for (let i = 0; i < 3; i++) {
    ids.push((await test.queue.queue(QUEUE, { runId: newRunId() })).messageId!);
  }
  const leases = new Map(await claim(test, 'early'));
  const [a, b, c] = ids as [string, string, string];
  // b is refused: the target pauses.
  expect(
    await run(
      test,
      QUEUE_REQUEUE,
      b,
      leases.get(b)!,
      0,
      'authRefusals',
      '1',
      'auth_refused',
      'auth_refused'
    )
  ).toEqual(['requeued', expect.any(String)]);
  const hk = keys.queueTargetHold(PREFIX);
  const pause = await redis.hgetall(hk);
  expect(pause).toMatchObject({ reason: 'auth_refused', level: '1' });
  // a and c were sent before the pause: their answers say nothing of the
  // target since, so neither an acknowledgement nor a reschedule ends it.
  expect(
    await run(test, QUEUE_ACK, a, leases.get(a)!, '0', 32, 60_000)
  ).toEqual(['acked']);
  expect(
    await run(
      test,
      QUEUE_REQUEUE,
      c,
      leases.get(c)!,
      60_000,
      '',
      '0',
      'clear',
      'rescheduled'
    )
  ).toEqual(['requeued', '']);
  expect(await redis.hgetall(hk)).toEqual(pause);

  // The pause ends: b probes, and its answer ends the hold. Only a
  // delivery claimed in a later millisecond than the pause began proves
  // anything about the target since, so the probe is not claimed in the
  // pause's own millisecond.
  await new Promise((resolve) => setTimeout(resolve, 5));
  await redis.hset(hk, 'until', (await redisNow(test)) - 1);
  await redis.zadd(keys.queueDue(), 0, b);
  await redis.zadd(keys.queueDueByPrefix(PREFIX), 0, b);
  const [[probe, lease]] = (await claim(test, 'probe')) as [
    readonly [string, string],
  ];
  expect(probe).toBe(b);
  expect(await run(test, QUEUE_ACK, b, lease, '0', 32, 60_000)).toEqual([
    'acked',
  ]);
  expect(await redis.exists(hk)).toBe(0);
});

it('keeps a slow probe the only delivery past its visibility while heartbeats renew it, and replaces a lost one', async () => {
  const test = make({ skipWorkers: true });
  const { redis, keys } = test.ctx;
  // Heartbeats a quarter of the visibility apart: a loaded runner's round
  // trips must not lapse the lease between two of them.
  const vt = 1000;
  for (let i = 0; i < 2; i++) {
    await test.queue.queue(QUEUE, { runId: newRunId() });
  }
  const hk = keys.queueTargetHold(PREFIX);
  await redis.hset(hk, {
    until: (await redisNow(test)) - 1,
    reason: 'auth_refused',
    level: 1,
    probe: '',
  });
  const first = await claim(test, 'probe', PREFIX, vt);
  expect(first).toHaveLength(1);
  const [probe, lease] = first[0]!;
  expect(await redis.hmget(hk, 'probe', 'probeLease')).toEqual([probe, lease]);
  const initialUntil = Number(await redis.hget(hk, 'until'));

  // Running three times its visibility timeout, renewed by heartbeats.
  for (let i = 0; i < 12; i++) {
    await sleep(vt / 4);
    expect(await run(test, QUEUE_EXTEND, vt, probe, lease)).toEqual([]);
    expect(await claim(test, `wait${i}`, PREFIX, vt)).toEqual([]);
  }
  expect(Number(await redis.hget(hk, 'until'))).toBeGreaterThan(
    initialUntil + 2 * vt
  );
  expect(await redis.pttl(hk)).toBeGreaterThan(0);

  // Its process died: once the lease lapses another delivery probes.
  await sleep(vt + 50);
  const next = await claim(test, 'next', PREFIX, vt);
  expect(next).toHaveLength(1);
  expect(await redis.hget(hk, 'probeLease')).toBe(next[0]![1]);
  // A probe given back (close()) frees the probe at once.
  expect(await run(test, QUEUE_RELEASE, ...next[0]!)).toEqual(['released']);
  const again = await claim(test, 'again', PREFIX, vt);
  expect(again).toHaveLength(1);
  expect(await redis.hget(hk, 'probeLease')).toBe(again[0]![1]);
  expect(await redis.exists(hk)).toBe(1);
});

it('retries a failing spec 9 step past the attempt cap inside its minimum span, a minute apart, while orchestration parks at the cap', async () => {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  const test = make();
  const { redis, keys } = test.ctx;
  failingWith500(test);
  const step = await enqueueSeeded(
    test,
    stepMessage(newRunId()),
    { deliveries: MAX_DELIVERY_ATTEMPTS - 1 },
    { idempotencyKey: 'step:floor' }
  );
  const orchestration = await enqueueSeeded(
    test,
    { runId: newRunId(), runSpecVersion: SPEC9 },
    { deliveries: MAX_DELIVERY_ATTEMPTS - 1 }
  );
  expect(
    await until(
      () => storedMessage(test, orchestration),
      (m) => m.state === 'parked'
    )
  ).toMatchObject({
    parkedReason: 'attempts_exhausted',
    deliveries: String(MAX_DELIVERY_ATTEMPTS),
  });
  const stored = await until(
    () => storedMessage(test, step),
    (m) => m.failures === '1'
  );
  expect(stored).toMatchObject({
    state: 'due',
    deliveries: String(MAX_DELIVERY_ATTEMPTS),
    lastError: 'http_error',
  });
  expect(stored.parkedGen).toBeUndefined();
  const dueAt = Number(await redis.zscore(keys.queueDue(), step));
  expect(dueAt - Number(stored.windowAt)).toBeGreaterThanOrEqual(
    EXHAUSTED_STEP_RETRY_DELAY_MS
  );
  expect(await redis.get(keys.queueIdempotency('step:floor'))).toBe(step);
});

it('keeps a refused spec 9 step past the refusal cap inside its minimum span, while orchestration parks at the cap', async () => {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  const test = make();
  const { redis, keys } = test.ctx;
  const refuse = async () =>
    Response.json(
      { code: QUEUE_AUTH_REFUSED_CODE },
      { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
    );
  test.queue.registerHandler(PREFIX, refuse);
  test.queue.registerHandler(OTHER, refuse);
  const step = await enqueueSeeded(test, stepMessage(newRunId()), {
    authRefusals: 4,
  });
  const orchestration = await enqueueSeeded(
    test,
    { runId: newRunId(), runSpecVersion: SPEC9 },
    { authRefusals: 4 },
    { queueName: OTHER_QUEUE }
  );
  expect(
    await until(
      () => storedMessage(test, orchestration),
      (m) => m.state === 'parked'
    )
  ).toMatchObject({ parkedReason: 'auth_refused', authRefusals: '5' });
  const stored = await until(
    () => storedMessage(test, step),
    (m) => m.authRefusals === '5'
  );
  expect(stored).toMatchObject({
    state: 'due',
    deliveries: '0',
    lastError: 'auth_refused',
  });
  expect(stored.parkedGen).toBeUndefined();
  expect(await redis.hget(keys.queueTargetHold(PREFIX), 'reason')).toBe(
    'auth_refused'
  );
  const dueAt = Number(await redis.zscore(keys.queueDue(), step));
  expect(dueAt - Number(stored.windowAt)).toBeGreaterThanOrEqual(
    EXHAUSTED_STEP_RETRY_DELAY_MS
  );
});
