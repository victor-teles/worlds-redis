import { Redis } from 'ioredis';
import { afterEach, describe, expect, inject, it, vi } from 'vitest';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_ENQUEUE,
  QUEUE_HANDOFF,
} from '../src/lua/queue.js';
import { STREAM_APPEND } from '../src/lua/streams.js';
import { evalScript, luaScript, unwrapReply } from '../src/redis.js';
import { createStreamer } from '../src/streamer.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import {
  createTestQueue,
  held,
  QUEUE,
  recordDeliveries,
  SPEC9,
  until,
} from './queue-helpers.js';
import { disconnectDuring } from './redis-faults.js';
import { createOf, createRun, event, logOf } from './storage-helpers.js';

const cleanup: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  await Promise.all(cleanup.splice(0).map((close) => close()));
});

function fixture(kind: 'owned' | 'borrowed' | 'isolated' = 'owned') {
  const keyPrefix = uniquePrefix('reply');
  const observer = createTestRedis();
  const borrowed =
    kind === 'owned'
      ? undefined
      : new Redis(inject('redisUrl'), {
          lazyConnect: true,
          autoResendUnfulfilledCommands: kind === 'isolated',
        });
  const sender = createTestQueue({
    keyPrefix,
    skipWorkers: true,
    redis: borrowed,
  });
  const { redis, keys } = sender.ctx;
  const streamer = createStreamer(sender.ctx);
  cleanup.push(async () => {
    try {
      await streamer.close();
      await sender.close();
      if (borrowed) expect(await borrowed.ping()).toBe('PONG');
    } finally {
      borrowed?.disconnect();
      observer.disconnect();
    }
  });
  return {
    redis,
    observer,
    keys,
    sender: sender.queue,
    streams: streamer.streams,
    borrowed,
  };
}

describe.each(['owned', 'borrowed', 'isolated'] as const)(
  '%s Redis command connection',
  (kind) => {
    it('keeps one owner when a committed enqueue loses its reply', async () => {
      const { redis, keys, sender, observer } = fixture(kind);
      await observer.script('LOAD', QUEUE_ENQUEUE.source);
      const worker = createTestQueue({ keyPrefix: keys.prefix });
      const hold = held();
      const { deliveries } = recordDeliveries(
        worker.queue,
        () => hold.released
      );
      try {
        await worker.queue.start();
        const sent = await disconnectDuring(
          redis,
          () =>
            sender.queue(QUEUE, { runId: newRunId(), runSpecVersion: SPEC9 }),
          async () => deliveries.length > 0
        );
        const id = deliveries[0]!.messageId;
        expect(sent.messageId).toBe(id);
        expect(await observer.hget(keys.queueMessage(id), 'state')).toBe(
          'inflight'
        );
        expect(await observer.zscore(keys.queueDue(), id)).toBeNull();
        hold.release();
        await until(
          () => observer.exists(keys.queueMessage(id)),
          (n) => n === 0
        );
        expect(deliveries).toHaveLength(1);
        expect(deliveries[0]).toMatchObject({ attempt: 1, deliveryCount: 1 });
      } finally {
        hold.release();
        await worker.close();
      }
    });

    it('appends each byte group once and can reconcile a lost close', async () => {
      const { redis, keys, streams, observer } = fixture(kind);
      const run = newRunId();
      await observer.script('LOAD', STREAM_APPEND.source);
      const bytes = new Uint8Array([0, 255, 13, 10]);
      await disconnectDuring(
        redis,
        () => streams.writeMulti!(run, 's', [bytes, 'B']),
        async () => (await observer.llen(keys.streamChunks('s'))) === 2
      );
      await disconnectDuring(
        redis,
        () => streams.close(run, 's'),
        async () => (await observer.hget(keys.streamMeta('s'), 'done')) === '1'
      );
      const page = await streams.getChunks!(run, 's');
      expect(page.done).toBe(true);
      expect(page.data.map((chunk) => chunk.data)).toEqual([
        bytes,
        new TextEncoder().encode('B'),
      ]);
    });
  }
);

it('reconciles a disconnect before Redis receives the command', async () => {
  const { redis, observer, keys, sender } = fixture();
  await observer.script('LOAD', QUEUE_ENQUEUE.source);
  const sent = await disconnectDuring(
    redis,
    () => sender.queue(QUEUE, { runId: newRunId() }),
    'before-send'
  );
  expect(await observer.zrange(keys.queueDue(), 0, -1)).toEqual([
    sent.messageId,
  ]);
});

it('remembers a step send past ACK but accepts a new send with the same key', async () => {
  const { redis, keys, observer, sender } = fixture();
  await observer.script('LOAD', QUEUE_ENQUEUE.source);
  const worker = createTestQueue({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  const step = {
    runId: newRunId(),
    stepId: 'step_1',
    stepName: 'work',
    runSpecVersion: SPEC9,
  };
  const send = () => sender.queue(QUEUE, step, { idempotencyKey: step.stepId });
  try {
    await worker.queue.start();
    const result = await disconnectDuring(
      redis,
      send,
      async () =>
        deliveries.length > 0 &&
        (await observer.exists(keys.queueMessage(deliveries[0]!.messageId))) ===
          0
    );
    expect(result.messageId).toBe(deliveries[0]!.messageId);
    expect(await observer.exists(keys.queueIdempotency(step.stepId))).toBe(0);
    const fresh = await send();
    expect(fresh.messageId).not.toBe(result.messageId);
    await until(
      () => observer.exists(keys.queueMessage(fresh.messageId!)),
      (n) => n === 0
    );
    expect(deliveries.map((d) => d.messageId)).toEqual([
      result.messageId,
      fresh.messageId,
    ]);
  } finally {
    await worker.close();
  }
});

it('retains the original ID and schedule of a live-key collision even after ACK', async () => {
  const { redis, keys, observer, sender } = fixture();
  const step = {
    runId: newRunId(),
    stepId: 'step_1',
    stepName: 'work',
    runSpecVersion: SPEC9,
  };
  const opts = { idempotencyKey: step.stepId };
  const first = await sender.queue(QUEUE, step, { ...opts, delaySeconds: 600 });
  const id = first.messageId!;
  const score = await observer.zscore(keys.queueDue(), id);
  const worker = createTestQueue({ keyPrefix: keys.prefix });
  const { deliveries } = recordDeliveries(worker.queue);
  try {
    const duplicate = await disconnectDuring(
      redis,
      () => sender.queue(QUEUE, step, opts),
      async () => {
        // Only the duplicate operation's own receipt proves it ran before ACK.
        const receipts = await observer.keys(keys.receipt('*'));
        if (receipts.length !== 2) return false;
        expect(await observer.zscore(keys.queueDue(), id)).toBe(score);
        await observer.zadd(keys.queueDue(), 0, id);
        await worker.queue.start();
        await until(
          () => observer.exists(keys.queueMessage(id)),
          (n) => n === 0
        );
        return true;
      }
    );
    expect(duplicate).toEqual(first);
    expect(deliveries.map((d) => d.messageId)).toEqual([id]);
    expect(await observer.zcard(keys.queueDue())).toBe(0);
  } finally {
    await worker.close();
  }
});

it('preserves a caller-selected database and suppresses reconnectOnError resend', async () => {
  const source = new Redis(inject('redisUrl'), {
    autoResendUnfulfilledCommands: false,
    reconnectOnError: () => 2,
  });
  try {
    await source.select(2);
    const sender = createTestQueue({ redis: source, skipWorkers: true });
    const { redis, keys } = sender.ctx;
    try {
      expect(redis).not.toBe(source);
      expect(redis.options.autoResendUnfulfilledCommands).toBe(false);
      expect(redis.options.reconnectOnError?.(new Error('test'))).toBe(true);
      const sent = await sender.queue.queue(QUEUE, { runId: newRunId() });
      expect(await source.zrange(keys.queueDue(), 0, -1)).toEqual([
        sent.messageId,
      ]);
    } finally {
      await sender.close();
    }
    expect(await source.ping()).toBe('PONG');
    expect(source.options.reconnectOnError?.(new Error('test'))).toBe(2);
  } finally {
    source.disconnect();
  }
});

it('protects a replayed write from input mutation and preserves identical concurrent appends', async () => {
  const { redis, observer, keys, streams } = fixture();
  const other = createTestQueue({ keyPrefix: keys.prefix, skipWorkers: true });
  const writer = createStreamer(other.ctx);
  const run = newRunId();
  const key = keys.streamChunks('s');
  const bytes = new Uint8Array([65]);
  await observer.script('LOAD', STREAM_APPEND.source);
  try {
    await disconnectDuring(
      redis,
      () => streams.write(run, 's', bytes),
      async () => {
        if ((await observer.llen(key)) !== 1) return false;
        bytes[0] = 66;
        await Promise.all([
          writer.streams.write(run, 's', 'A'),
          writer.streams.write(run, 's', 'A'),
        ]);
        return true;
      }
    );
    expect(await observer.lrange(key, 0, -1)).toEqual(['A', 'A', 'A']);
  } finally {
    await writer.close();
    await other.close();
  }
});

it('recovers a lost claim through expiry without running an unconfirmed handler', async () => {
  const { sender, keys, observer } = fixture();
  await observer.script('LOAD', QUEUE_CLAIM.source);
  const worker = createTestQueue({
    keyPrefix: keys.prefix,
    workerConcurrency: 1,
  });
  const { deliveries } = recordDeliveries(worker.queue);
  const log = vi.spyOn(console, 'error').mockImplementation(() => {});
  try {
    await worker.queue.start();
    const sent = await disconnectDuring(
      worker.ctx.redis,
      () => sender.queue(QUEUE, { runId: newRunId(), runSpecVersion: SPEC9 }),
      async () => (await observer.zcard(keys.queueInflight())) === 1
    );
    await until(
      () => log.mock.calls.length,
      (n) => n > 0
    );
    expect(log).toHaveBeenCalledWith(
      expect.any(String),
      expect.objectContaining({
        error: expect.stringContaining('unknown for queue_claim'),
      })
    );
    expect(deliveries).toHaveLength(0);
    const id = sent.messageId!;
    // Advance the Redis lease deadline only after the failed claim was observed.
    await observer.zadd(keys.queueInflight(), 'XX', 0, id);
    await until(
      () => observer.exists(keys.queueMessage(id)),
      (n) => n === 0
    );
    expect(deliveries).toMatchObject([
      { messageId: id, attempt: 2, deliveryCount: 2 },
    ]);
  } finally {
    log.mockRestore();
    await worker.close();
  }
});

it.each(['ack', 'handoff'] as const)(
  'does not resend a lost %s',
  async (mode) => {
    const { sender, keys, observer } = fixture();
    const handoff = mode === 'handoff';
    await observer.script('LOAD', (handoff ? QUEUE_HANDOFF : QUEUE_ACK).source);
    const worker = createTestQueue({
      keyPrefix: keys.prefix,
      workerConcurrency: 1,
    });
    const hold = held();
    const { deliveries } = recordDeliveries(worker.queue, async (d) => {
      if (d.deliveryCount === 1) {
        await hold.released;
        if (handoff) return { timeoutSeconds: 0 };
      }
    });
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await worker.queue.start();
      const sent = await sender.queue(QUEUE, {
        runId: newRunId(),
        runSpecVersion: SPEC9,
      });
      const key = keys.queueMessage(sent.messageId!);
      await until(
        () => deliveries.length,
        (n) => n === 1
      );
      await disconnectDuring(
        worker.ctx.redis,
        async () => hold.release(),
        async () =>
          handoff
            ? (await observer.hget(key, 'handoffs')) === '1'
            : (await observer.exists(key)) === 0
      );
      await until(
        () => log.mock.calls.length,
        (n) => n > 0
      );
      expect(log).toHaveBeenCalledWith(
        expect.any(String),
        expect.objectContaining({
          error: expect.stringContaining(`unknown for queue_${mode}`),
        })
      );
      await until(
        () => observer.exists(key),
        (n) => n === 0
      );
      expect(
        deliveries.map((d) => [d.messageId, d.attempt, d.deliveryCount])
      ).toEqual(
        handoff
          ? [
              [sent.messageId, 1, 1],
              [sent.messageId, 1, 2],
            ]
          : [[sent.messageId, 1, 1]]
      );
      expect(await observer.zcard(keys.queueInflight())).toBe(0);
    } finally {
      log.mockRestore();
      hold.release();
      await worker.close();
    }
  }
);

function storageFixture() {
  const { redis, keys, observer } = fixture('borrowed');
  const world = createTestWorld({
    redis,
    keyPrefix: keys.prefix,
    skipWorkers: true,
  });
  cleanup.push(() => world.close());
  return { redis, keys, observer, world, create: createOf(world) };
}

const unknown = { code: 'REDIS_WRITE_OUTCOME_UNKNOWN' };

it('does not repeat a step start or attach its arguments to the error', async () => {
  const { redis, observer, keys, world, create } = storageFixture();
  const run = await createRun(world);
  const correlationId = 'step_1';
  await create(
    run,
    event('step_created', {
      specVersion: SPEC9,
      correlationId,
      eventData: { stepName: 'test', input: new Uint8Array([1]) },
    })
  );
  const start = () =>
    create(run, event('step_started', { specVersion: SPEC9, correlationId }));
  const outcome = disconnectDuring(
    redis,
    start,
    async () =>
      (await observer.hget(keys.step(run, correlationId), 'attempt')) === '1'
  );
  await expect(outcome).rejects.toMatchObject(unknown);
  await expect(outcome).rejects.not.toHaveProperty('command');
  expect((await world.steps.get(run, correlationId)).attempt).toBe(1);
  expect((await logOf(world, run)).types).toEqual([
    'run_created',
    'run_started',
    'step_created',
    'step_started',
  ]);
});

it.each([false, true])(
  'leaves one hook event after a lost out-of-band reply (resume ID %s)',
  async (keyed) => {
    const { redis, observer, keys, world, create } = storageFixture();
    const run = await createRun(world);
    const correlationId = 'hook_1';
    const token = 'test-hook';
    await create(
      run,
      event('hook_created', { correlationId, eventData: { token } })
    );
    const receive = () =>
      create(
        run,
        event('hook_received', {
          correlationId,
          eventData: { token, payload: new Uint8Array([1]) },
        }),
        keyed ? { resumeId: 'res_1' } : undefined
      );
    await expect(
      disconnectDuring(
        redis,
        receive,
        async () => (await observer.hlen(keys.events(run))) === 4
      )
    ).rejects.toMatchObject(unknown);
    const log = await logOf(world, run);
    expect(log.types).toEqual([
      'run_created',
      'run_started',
      'hook_created',
      'hook_received',
    ]);
    if (keyed) {
      expect((await receive()).event).toEqual(log.events[3]);
      expect(await observer.hlen(keys.events(run))).toBe(4);
    }
  }
);

it('retains exactly one reservation and fences a stale rate retry', async () => {
  const { redis, observer, keys, world, create } = storageFixture();
  const run = await createRun(world, { specVersion: 10 });
  const expectedSeqInBand = (await logOf(world, run)).snapshot!.seqInBand;
  const reserve = () =>
    create(
      run,
      event('rate_created', {
        specVersion: 10,
        correlationId: 'rate_1',
        eventData: {
          key: 'shared',
          limit: 1,
          periodMs: 60_000,
          expiresAt: new Date(Date.now() + 120_000),
          creatorMessageId: 'msg_1',
        },
      }),
      { inBand: true, expectedSeqInBand }
    );
  const key = keys.rate('shared');
  let committed: string | null = null;
  await expect(
    disconnectDuring(redis, reserve, async () => {
      committed = await observer.get(key);
      return committed !== null;
    })
  ).rejects.toMatchObject(unknown);
  await expect(reserve()).rejects.toMatchObject({
    name: 'InBandSupersededError',
  });
  expect(await observer.get(key)).toBe(committed);
  const log = await logOf(world, run);
  expect(log.types).toEqual(['run_created', 'run_started', 'rate_acquired']);
  expect(log.snapshot?.seqInBand).toBe(expectedSeqInBand + 1);
});

it.each(['save', 'delete'] as const)(
  'does not replay a snapshot %s over a newer snapshot',
  async (mode) => {
    const { redis, observer, keys, world } = storageFixture();
    const run = newRunId();
    const key = keys.snapshot(run);
    const snapshots = world.experimental_snapshots!;
    const metadata = {
      eventsCursor: 'evnt_00000000000000000000000004',
      createdAt: new Date(),
      eventCount: 4,
      formatVersion: 4,
    };
    const save = () => snapshots.save(run, new Uint8Array([1]), metadata);
    if (mode === 'delete') await save();
    const newer = createTestWorld({
      keyPrefix: keys.prefix,
      skipWorkers: true,
    });
    try {
      await expect(
        disconnectDuring(
          redis,
          mode === 'save' ? save : () => snapshots.delete(run),
          async () => {
            if ((await observer.exists(key)) !== (mode === 'save' ? 1 : 0))
              return false;
            await newer.experimental_snapshots!.save(
              run,
              new Uint8Array([2]),
              metadata
            );
            return true;
          }
        )
      ).rejects.toMatchObject(unknown);
      expect((await snapshots.load(run))?.data).toEqual(new Uint8Array([2]));
    } finally {
      await newer.close();
    }
  }
);

it('checks request identity, cold cache fallback and a delayed packet after expiry', async () => {
  const { redis, observer, keys } = fixture();
  // A unique script SHA exercises NOSCRIPT without flushing other tests' cache.
  const cold = luaScript(
    STREAM_APPEND.name,
    STREAM_APPEND.source,
    `-- ${newRunId()}`
  );
  const run = newRunId();
  const operation = `${Date.now() + 1_000}:test`;
  const send = (chunks: string[]) =>
    evalScript(
      redis,
      cold,
      [],
      [keys.prefix, 's', run, '0', ...chunks, operation]
    );
  expect(await send(['ab', 'c'])).toEqual(['ok', 1]);
  expect(await send(['ab', 'c'])).toEqual(['ok', 1]);
  const key = keys.receipt(operation);
  expect(await observer.pttl(key)).toBeGreaterThan(0);
  expect(await observer.pttl(key)).toBeLessThanOrEqual(6_500);
  const mismatch = await send(['a', 'bc']);
  expect(() => unwrapReply(cold, mismatch)).toThrow(/different arguments/);
  await until(
    () => observer.exists(key),
    (n) => n === 0
  );
  expect(await send(['ab', 'c'])).toEqual(['unknown']);
  expect(await observer.lrange(keys.streamChunks('s'), 0, -1)).toEqual([
    'ab',
    'c',
  ]);
  expect(await observer.exists(key)).toBe(0);
});

it('enforces the resend policy even when a URL asks ioredis to replay', async () => {
  const url = new URL(inject('redisUrl'));
  url.searchParams.set('autoResendUnfulfilledCommands', 'true');
  const sender = createTestQueue({ url: url.toString(), skipWorkers: true });
  try {
    expect(sender.ctx.redis.options.autoResendUnfulfilledCommands).toBe(false);
  } finally {
    await sender.close();
  }
});

it('reports uncertainty after two timeouts and never dispatches a third append', async () => {
  const client = new Redis(inject('redisUrl'), {
    autoResendUnfulfilledCommands: false,
    commandTimeout: 250,
  });
  const prefix = uniquePrefix('timeout');
  const world = createTestWorld({
    redis: client,
    keyPrefix: prefix,
    skipWorkers: true,
  });
  const run = newRunId();
  try {
    await client.script('LOAD', STREAM_APPEND.source);
    const calls = vi.spyOn(client, 'evalsha');
    client.stream.pause();
    try {
      await expect(
        world.streams.write(run, 's', 'first')
      ).rejects.toMatchObject(unknown);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[1]).toEqual(calls.mock.calls[0]);
    } finally {
      calls.mockRestore();
      client.stream.resume();
    }
    const page = await world.streams.getChunks!(run, 's');
    expect(page.data).toHaveLength(1);
  } finally {
    await world.close();
    client.disconnect();
  }
});

it('preserves order across a lost coalesced append, a batch split and close', async () => {
  const { redis, observer, keys, streams } = fixture();
  const run = newRunId();
  const key = keys.streamChunks('s');
  const expected = Array.from({ length: 1_002 }, (_, i) => String(i));
  await observer.script('LOAD', STREAM_APPEND.source);
  await disconnectDuring(
    redis,
    () =>
      Promise.all([
        ...expected.map((chunk) => streams.write(run, 's', chunk)),
        streams.close(run, 's'),
      ]),
    async () => (await observer.llen(key)) === 1000
  );
  expect(await observer.lrange(key, 0, -1)).toEqual(expected);
  expect((await streams.getInfo!(run, 's')).done).toBe(true);
});

it('never applies a partial script twice after losing its error reply', async () => {
  const { redis, observer, keys, streams } = fixture();
  const key = keys.streamChunks('s');
  // An existing wrong-type registration causes a Lua error *after* RPUSH.
  const run = newRunId();
  await observer.set(keys.runStreams(run), 'wrong-type');
  await observer.script('LOAD', STREAM_APPEND.source);

  await expect(
    disconnectDuring(
      redis,
      () => streams.write(run, 's', 'A'),
      async () => (await observer.llen(key)) === 1
    )
  ).rejects.toMatchObject(unknown);
  expect(await observer.lrange(key, 0, -1)).toEqual(['A']);
});

it('accepts the first send on a private connection for a ready client with offline queuing disabled', async () => {
  const source = new Redis(inject('redisUrl'), {
    lazyConnect: true,
    enableOfflineQueue: false,
  });
  try {
    await source.connect();
    const worker = createTestQueue({ redis: source });
    try {
      const { deliveries } = recordDeliveries(worker.queue);
      const sent = await worker.queue.queue(QUEUE, { runId: newRunId() });
      expect(worker.ctx.redis).not.toBe(source);
      expect(worker.ctx.redis.options.enableOfflineQueue).toBe(false);
      expect(worker.ctx.redis.options.maxRetriesPerRequest).toBe(
        source.options.maxRetriesPerRequest
      );
      await worker.queue.start();
      await until(
        () => deliveries.length,
        (n) => n === 1
      );
      expect(deliveries[0]!.messageId).toBe(sent.messageId);
    } finally {
      await worker.close();
    }
    expect(source.options.enableOfflineQueue).toBe(false);
    expect(source.options.autoResendUnfulfilledCommands).toBe(true);
    expect(await source.ping()).toBe('PONG');
  } finally {
    source.disconnect();
  }
});
