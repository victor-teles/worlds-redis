/**
 * `events.createBatch` against real Redis: a batch is its items' single
 * creates under one fence check, in one script. Parity with singles on
 * every spec lane, per-item outcomes and dependent refusals, the fence and
 * a race between two writers, lost replies, unsupported shapes, size
 * bounds, legacy runs and the skipped-slot report.
 */
import { InBandSupersededError } from '@workflow/errors';
import type {
  AnyEventRequest,
  BatchEventRequest,
  CreateEventBatchParams,
  EventBatchResult,
  EventResult,
} from '@workflow/world';
import { eventIdToSlot, IN_BAND_SEQ_AT_RUN_CREATION } from '@workflow/world';
import { Redis } from 'ioredis';
import { afterAll, afterEach, describe, expect, inject, it, vi } from 'vitest';
import type { RedisWorld } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import { CREATE_EVENT_BATCH_SOURCE } from '../src/lua/event-batch.js';
import { MAX_BATCH_EVENTS } from '../src/storage/event-request.js';
import { createTestRedis, createTestWorld, newRunId } from './helpers.js';
import { disconnectDuring } from './redis-faults.js';
import {
  createOf,
  createRun,
  event,
  keyPrefixOf,
  logOf,
  stateOf,
  storageTestWorld,
} from './storage-helpers.js';

const SPEC9 = 9;
const SPEC10 = 10;

const redis = createTestRedis();
const world = storageTestWorld('event-batch');
const create = createOf(world);
const cleanup: Array<() => Promise<unknown>> = [];

afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(cleanup.splice(0).map((close) => close()));
});
afterAll(async () => {
  await world.close();
  await redis.quit();
});

/** A batch item that may hold any event, so a test can send any request. */
type Item = Omit<BatchEventRequest, 'event'> & { event: AnyEventRequest };

type CreateBatch = (
  runId: string,
  events: Item[],
  params?: CreateEventBatchParams
) => Promise<EventBatchResult>;

function batchOf(w: RedisWorld): CreateBatch {
  const createBatch = w.events.createBatch;
  if (!createBatch) throw new Error('the World has no events.createBatch');
  return createBatch.bind(w.events) as CreateBatch;
}

const batch = batchOf(world);
const keys = createKeys(keyPrefixOf(world));

/** Bytes with a 0, a 255 and `length` in all. */
function bytes(length: number, seed = 1): Uint8Array {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i++) out[i] = (seed * 31 + i * 7) % 256;
  if (length > 1) {
    out[0] = 0;
    out[length - 1] = 255;
  }
  return out;
}

const stepCreated = (id: string, spec: number, input = bytes(3)) =>
  event('step_created', {
    correlationId: id,
    specVersion: spec,
    eventData: { stepName: 'add', input },
  });
/** A step's creating start: an inline step on spec >= 9, a lazy one on 8. */
const lazyStart = (id: string, spec: number, input = bytes(5)) =>
  event('step_started', {
    correlationId: id,
    specVersion: spec,
    eventData: { stepName: 'add', input, inline: true },
  });
const stepStarted = (id: string, spec: number) =>
  event('step_started', { correlationId: id, specVersion: spec });
const stepCompleted = (id: string, spec: number, result = bytes(2)) =>
  event('step_completed', {
    correlationId: id,
    specVersion: spec,
    eventData: { result },
  });
const stepFailed = (id: string, spec: number) =>
  event('step_failed', {
    correlationId: id,
    specVersion: spec,
    eventData: { error: bytes(40, 3) },
  });
const stepRetrying = (id: string, spec: number, retryAfter?: Date) =>
  event('step_retrying', {
    correlationId: id,
    specVersion: spec,
    eventData: {
      error: bytes(20, 5),
      ...(retryAfter && { retryAfter }),
    },
  });
const waitCreated = (id: string, spec: number) =>
  event('wait_created', {
    correlationId: id,
    specVersion: spec,
    eventData: { resumeAt: new Date(Date.UTC(2030, 0, 1)) },
  });
const waitCompleted = (id: string, spec: number) =>
  event('wait_completed', { correlationId: id, specVersion: spec });

/** The run's in-band count, as a writer adopts it from a load. */
async function countOf(w: RedisWorld, runId: string): Promise<number> {
  return (await logOf(w, runId)).snapshot!.seqInBand;
}

const inBandParams = async (w: RedisWorld, runId: string) => ({
  inBand: true,
  expectedSeqInBand: await countOf(w, runId),
});

/**
 * Every key under `prefix` with its contents, the prefix taken off the key
 * and bytes kept as latin1. The orchestration hash's `wgenAt` (Redis's own
 * clock) is left out; everything else must match.
 */
async function dumpOf(prefix: string): Promise<Record<string, unknown>> {
  const out: Record<string, unknown> = {};
  let cursor = '0';
  const text = (b: Buffer) => b.toString('latin1');
  do {
    const [next, found] = await redis.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      1000
    );
    cursor = next;
    for (const key of found) {
      const name = key.slice(prefix.length);
      const type = await redis.type(key);
      if (type === 'hash') {
        const h = await redis.hgetallBuffer(key);
        const fields: Record<string, string> = {};
        for (const [field, value] of Object.entries(h)) {
          if (field !== 'wgenAt') fields[field] = text(value);
        }
        out[name] = fields;
      } else if (type === 'list') {
        out[name] = (await redis.lrangeBuffer(key, 0, -1)).map(text);
      } else if (type === 'set') {
        out[name] = (await redis.smembersBuffer(key)).map(text).sort();
      } else if (type === 'zset') {
        out[name] = await redis.zrange(key, 0, -1, 'WITHSCORES');
      } else if (type === 'string') {
        out[name] = text((await redis.getBuffer(key)) as Buffer);
      } else {
        out[name] = type;
      }
    }
  } while (cursor !== '0');
  return out;
}

/** Creates (and starts) run `runId` at `spec`, optionally with zero retention. */
async function startRun(
  w: RedisWorld,
  runId: string,
  spec: number,
  options: { zeroRetention?: boolean } = {}
) {
  const c = createOf(w);
  await c(
    runId,
    event('run_created', {
      specVersion: spec,
      eventData: {
        deploymentId: 'dpl_test',
        workflowName: 'wf',
        input: bytes(8),
        ...(options.zeroRetention && {
          attributes: { $retention: '0' },
          allowReservedAttributes: true,
        }),
      },
    })
  );
  await c(
    runId,
    event('run_started', { specVersion: spec }),
    spec >= SPEC9
      ? { inBand: true, expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION }
      : undefined
  );
}

/** The same item without its occurredAt-independent parts: what a single create takes. */
async function writeSingly(
  w: RedisWorld,
  runId: string,
  items: Item[],
  inBand: boolean
): Promise<EventResult[]> {
  const results: EventResult[] = [];
  for (const item of items) {
    results.push(
      await createOf(w)(runId, item.event, {
        ...(inBand && (await inBandParams(w, runId))),
        ...(item.occurredAt && { occurredAt: item.occurredAt }),
      })
    );
  }
  return results;
}

/**
 * Runs `phases` on one run id in two Worlds under separate prefixes, each
 * phase as single creates in one and as one batch in the other, at the same
 * (fake) time, then compares everything observable: each item's result with
 * its single create's, and every key under both prefixes.
 */
async function expectParity(options: {
  spec: number;
  inBand: boolean;
  zeroRetention?: boolean;
  setup?: (w: RedisWorld, runId: string) => Promise<void>;
  phases: Item[][];
}) {
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(new Date());
  const one = storageTestWorld('batch-singles');
  const many = storageTestWorld('batch-batched');
  cleanup.push(
    () => one.close(),
    () => many.close()
  );
  const runId = newRunId();
  for (const w of [one, many]) {
    await startRun(w, runId, options.spec, options);
    await options.setup?.(w, runId);
  }
  const batched: EventBatchResult[] = [];
  for (const items of options.phases) {
    const singles = await writeSingly(one, runId, items, options.inBand);
    const result = await batchOf(many)(
      runId,
      items,
      options.inBand ? await inBandParams(many, runId) : undefined
    );
    batched.push(result);
    expect(result.results.map((r) => [r.status, r.error])).toEqual(
      items.map(() => [200, undefined])
    );
    if (options.inBand) {
      expect(result.allocated).toBe(
        singles.reduce((sum, r) => sum + (r.allocated ?? 0), 0)
      );
    } else {
      expect(result.allocated).toBeUndefined();
    }
    result.results.forEach((item, i) => {
      const single = singles[i]!;
      expect(item.event).toEqual(single.event);
      expect(item.step).toEqual(single.step);
      expect(item.wait).toEqual(single.wait);
      if (options.inBand && items[i]!.occurredAt) {
        expect(item.event!.createdAt).toEqual(items[i]!.occurredAt);
      }
    });
  }
  expect(await dumpOf(keyPrefixOf(many))).toEqual(
    await dumpOf(keyPrefixOf(one))
  );
  // Not a vacuous comparison: the log holds what the phases wrote.
  const log = await logOf(many, runId);
  expect(log.slots).toEqual(log.slots.map((_, i) => i + 1));
  return { runId, many, batched, log };
}

/** Distinct times, one per item, as the orchestrator would choose them. */
function timed(items: AnyEventRequest[], from: number): Item[] {
  return items.map((e, i) => ({
    event: e,
    occurredAt: new Date(Date.UTC(2026, 11, 1, 0, 0, 0, from + i * 3)),
  }));
}

it('offers events.createBatch, and takes no rate event in a batch', () => {
  expect(typeof world.events.createBatch).toBe('function');
  expect(world.capabilities?.rateEventsInBatch).toBeUndefined();
});

describe('event batch: parity with single creates', () => {
  it.each([SPEC9, SPEC10])(
    'stores the same log, entities, counters and bytes (in-band, spec %s)',
    async (spec) => {
      const { log } = await expectParity({
        spec,
        inBand: true,
        phases: [
          timed(
            [
              lazyStart('step_a', spec, bytes(200, 2)),
              lazyStart('step_b', spec, bytes(4)),
              stepCreated('step_c', spec, bytes(90, 7)),
              waitCreated('wait_d', spec),
              // Several writes for one step: its outcome behind its creation.
              stepCompleted('step_a', spec, bytes(100, 9)),
              stepFailed('step_b', spec),
            ],
            10
          ),
          timed(
            [
              stepStarted('step_c', spec),
              stepRetrying('step_c', spec),
              stepStarted('step_c', spec),
              stepCompleted('step_c', spec, bytes(70, 4)),
              waitCompleted('wait_d', spec),
            ],
            100
          ),
        ],
      });
      expect(log.types).toEqual([
        'run_created',
        'run_started',
        'step_started',
        'step_started',
        'step_created',
        'wait_created',
        'step_completed',
        'step_failed',
        'step_started',
        'step_retrying',
        'step_started',
        'step_completed',
        'wait_completed',
      ]);
    }
  );

  it.each([6, 7, 8])(
    'stores the same log, entities, counters and bytes (out of band, spec %s)',
    async (spec) => {
      const { log } = await expectParity({
        spec,
        inBand: false,
        phases: [
          [
            // The born-running pair, its input on the step_created.
            { event: stepCreated('step_a', spec, bytes(200, 2)) },
            { event: stepStarted('step_a', spec) },
            { event: stepCreated('step_b', spec) },
            { event: waitCreated('wait_c', spec) },
            // A lazy start: below spec 9 it writes its step_created too.
            { event: lazyStart('step_e', spec, bytes(120, 6)) },
          ],
          [
            // Out-of-band outcomes record orchestration work, per item.
            { event: stepCompleted('step_a', spec, bytes(100, 9)) },
            {
              event: stepRetrying(
                'step_b',
                spec,
                new Date(Date.UTC(2030, 0, 1))
              ),
            },
            { event: stepFailed('step_e', spec) },
            { event: waitCompleted('wait_c', spec) },
          ],
        ],
      });
      expect(log.types).toEqual([
        'run_created',
        'run_started',
        'step_created',
        'step_started',
        'step_created',
        'wait_created',
        'step_created',
        'step_started',
        'step_completed',
        'step_retrying',
        'step_failed',
        'wait_completed',
      ]);
    }
  );

  it('keeps no payload for late outcomes on an expired run, as singles', async () => {
    const { batched } = await expectParity({
      spec: SPEC10,
      inBand: false,
      zeroRetention: true,
      async setup(w, runId) {
        const c = createOf(w);
        for (const e of [
          lazyStart('step_a', SPEC10, bytes(80)),
          lazyStart('step_b', SPEC10, bytes(80, 3)),
          event('run_completed', {
            specVersion: SPEC10,
            eventData: { output: bytes(30) },
          }),
        ]) {
          await c(runId, e, await inBandParams(w, runId));
        }
      },
      phases: [
        [
          { event: stepCompleted('step_a', SPEC10, bytes(90, 8)) },
          { event: stepFailed('step_b', SPEC10) },
        ],
      ],
    });
    for (const item of batched[0]!.results) {
      expect(item.event!.eventData).toBeUndefined();
    }
  });
});

describe('event batch: per-item outcomes', () => {
  it('commits the survivors on dense slots, in input order, and refuses dependents', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    await create(
      runId,
      stepCreated('step_x', SPEC10),
      await inBandParams(world, runId)
    );
    const before = await logOf(world, runId);
    const xBefore = await redis.hgetall(keys.step(runId, 'step_x'));
    const result = await batch(
      runId,
      [
        { event: stepCreated('step_y', SPEC10) },
        { event: stepCreated('step_x', SPEC10) },
        { event: stepCompleted('step_x', SPEC10) },
        { event: stepCompleted('step_y', SPEC10) },
        { event: waitCreated('wait_z', SPEC10) },
      ],
      { inBand: true, expectedSeqInBand: before.snapshot!.seqInBand }
    );
    expect(result.results.map((r) => [r.status, r.error])).toEqual([
      [200, undefined],
      [409, 'conflict'],
      [409, 'batch-earlier-item-failed'],
      [200, undefined],
      [200, undefined],
    ]);
    expect(result.results[1]!.event).toBeUndefined();
    const seq = before.snapshot!.seq;
    expect(
      result.results
        .filter((r) => r.status === 200)
        .map((r) => [eventIdToSlot(r.event!.eventId), r.event!.correlationId])
    ).toEqual([
      [seq + 1, 'step_y'],
      [seq + 2, 'step_y'],
      [seq + 3, 'wait_z'],
    ]);
    expect(result.allocated).toBe(3);
    const after = await logOf(world, runId);
    expect(after.slots).toEqual(after.slots.map((_, i) => i + 1));
    expect(after.snapshot).toEqual({
      seq: seq + 3,
      seqInBand: before.snapshot!.seqInBand + 3,
    });
    // The refused items wrote nothing.
    expect(await redis.hgetall(keys.step(runId, 'step_x'))).toEqual(xBefore);
    expect(
      await redis.lrange(keys.correlation(runId, 'step_x'), 0, -1)
    ).toHaveLength(1);
  });

  it('refuses every later item of a refused entity, and nothing else', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const done = await batch(
      runId,
      [
        { event: lazyStart('step_a', SPEC10) },
        { event: stepCompleted('step_a', SPEC10) },
      ],
      await inBandParams(world, runId)
    );
    expect(done.results.map((r) => r.status)).toEqual([200, 200]);
    const stepBefore = await redis.hgetall(keys.step(runId, 'step_a'));
    const refused = await batch(
      runId,
      [
        // A completed step refuses another start, and so everything behind it.
        { event: stepStarted('step_a', SPEC10) },
        { event: stepRetrying('step_a', SPEC10) },
        { event: lazyStart('step_b', SPEC10) },
        { event: stepFailed('step_a', SPEC10) },
      ],
      await inBandParams(world, runId)
    );
    expect(refused.results.map((r) => [r.status, r.error])).toEqual([
      [409, 'conflict'],
      [409, 'batch-earlier-item-failed'],
      [200, undefined],
      [409, 'batch-earlier-item-failed'],
    ]);
    expect(refused.allocated).toBe(1);
    expect(await redis.hgetall(keys.step(runId, 'step_a'))).toEqual(stepBefore);
  });

  it('answers each refusal with the status its single create has', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const later = new Date(Date.now() + 60_000);
    for (const e of [
      stepCreated('step_r', SPEC10),
      stepRetrying('step_r', SPEC10, later),
    ]) {
      await create(runId, e, await inBandParams(world, runId));
    }
    const early = await batch(
      runId,
      [
        { event: stepStarted('step_r', SPEC10) },
        { event: stepCompleted('step_missing', SPEC10) },
        { event: waitCompleted('wait_missing', SPEC10) },
      ],
      await inBandParams(world, runId)
    );
    expect(early.results.map((r) => [r.status, r.error])).toEqual([
      [425, 'too-early'],
      [404, 'not-found'],
      [404, 'not-found'],
    ]);
    expect(early.allocated).toBe(0);
    await create(
      runId,
      event('run_completed', {
        specVersion: SPEC10,
        eventData: { output: bytes(1) },
      }),
      await inBandParams(world, runId)
    );
    const ended = await batch(
      runId,
      [
        { event: stepCreated('step_new', SPEC10) },
        { event: stepStarted('step_r', SPEC10) },
        { event: waitCreated('wait_new', SPEC10) },
        // A step still running when its run ended may settle.
        { event: stepFailed('step_r', SPEC10) },
      ],
      await inBandParams(world, runId)
    );
    expect(ended.results.map((r) => [r.status, r.error])).toEqual([
      [409, 'conflict'],
      [410, 'run-expired'],
      [409, 'conflict'],
      [409, 'batch-earlier-item-failed'],
    ]);
  });

  it('decodes each item with its own blobs (echo indexes per item)', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const inputs = [bytes(300, 1), bytes(17, 2), bytes(64, 3), bytes(1, 4)];
    const result = await batch(
      runId,
      inputs.map((input, i) => ({
        event: lazyStart(`step_${i}`, SPEC10, input),
      })),
      await inBandParams(world, runId)
    );
    result.results.forEach((item, i) => {
      expect((item.event!.eventData as { input: Uint8Array }).input).toEqual(
        inputs[i]
      );
      expect(item.step!.input).toEqual(inputs[i]);
    });
  });
});

describe('event batch: the fence', () => {
  it('refuses a stale batch before any state check and writes nothing', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const count = await countOf(world, runId);
    await create(runId, lazyStart('step_a', SPEC10), {
      inBand: true,
      expectedSeqInBand: count,
    });
    const before = await stateOf(redis, keyPrefixOf(world));
    // The first item would be a 409 on state; the stale count answers first.
    const error = await batch(
      runId,
      [
        { event: lazyStart('step_a', SPEC10) },
        { event: stepCreated('step_z', SPEC10) },
        { event: stepCompleted('step_a', SPEC10) },
      ],
      { inBand: true, expectedSeqInBand: count }
    ).then(
      () => undefined,
      (e: unknown) => e
    );
    expect(InBandSupersededError.is(error)).toBe(true);
    expect(error).toMatchObject({ seqInBand: count + 1 });
    expect(await stateOf(redis, keyPrefixOf(world))).toEqual(before);
  });

  it('lets one of two racing writers commit and leaves nothing of the other', async () => {
    const prefix = keyPrefixOf(world);
    const second = createTestWorld({ keyPrefix: prefix });
    cleanup.push(() => second.close());
    for (let round = 0; round < 5; round++) {
      const runId = await createRun(world, { specVersion: SPEC10 });
      const count = await countOf(world, runId);
      const writer = (w: RedisWorld, tag: string) =>
        batchOf(w)(
          runId,
          [
            { event: lazyStart(`step_${tag}1`, SPEC10) },
            { event: stepCreated(`step_${tag}2`, SPEC10) },
            { event: waitCreated(`wait_${tag}3`, SPEC10) },
            { event: stepCompleted(`step_${tag}1`, SPEC10) },
          ],
          { inBand: true, expectedSeqInBand: count }
        );
      const settled = await Promise.allSettled([
        writer(world, `a${round}_`),
        writer(second, `b${round}_`),
      ]);
      const won = settled.findIndex((s) => s.status === 'fulfilled');
      expect(won).toBeGreaterThanOrEqual(0);
      const lost = settled[1 - won] as PromiseRejectedResult;
      expect(InBandSupersededError.is(lost.reason)).toBe(true);
      const [winner, loser] =
        won === 0 ? [`a${round}_`, `b${round}_`] : [`b${round}_`, `a${round}_`];
      const log = await logOf(world, runId);
      expect(log.events.slice(2).map((e) => e.correlationId)).toEqual([
        `step_${winner}1`,
        `step_${winner}2`,
        `wait_${winner}3`,
        `step_${winner}1`,
      ]);
      expect(log.snapshot!.seqInBand).toBe(count + 4);
      // Nothing of the loser anywhere: keys, members, fields or values.
      expect(JSON.stringify(await dumpOf(prefix))).not.toContain(`_${loser}`);
      // Sent again with its stale count, it still writes nothing.
      const before = await stateOf(redis, prefix);
      await expect(
        writer(loser.startsWith('a') ? world : second, loser)
      ).rejects.toMatchObject({ name: 'InBandSupersededError' });
      expect(await stateOf(redis, prefix)).toEqual(before);
    }
  });
});

describe('event batch: a lost reply', () => {
  function lostReplyFixture() {
    const prefix = keyPrefixOf(world);
    const borrowed = new Redis(inject('redisUrl'), {
      lazyConnect: true,
      autoResendUnfulfilledCommands: false,
    });
    const sender = createTestWorld({
      redis: borrowed,
      keyPrefix: prefix,
      skipWorkers: true,
    });
    cleanup.push(async () => {
      await sender.close();
      borrowed.disconnect();
    });
    return { borrowed, sender };
  }
  const unknown = { code: 'REDIS_WRITE_OUTCOME_UNKNOWN' };

  it('commits an in-band batch once, and the fence refuses its resend', async () => {
    const { borrowed, sender } = lostReplyFixture();
    await redis.script('LOAD', CREATE_EVENT_BATCH_SOURCE.join('\n'));
    const runId = await createRun(world, { specVersion: SPEC10 });
    const params = await inBandParams(world, runId);
    const items: Item[] = [
      { event: lazyStart('step_a', SPEC10) },
      { event: stepCompleted('step_a', SPEC10) },
      { event: lazyStart('step_b', SPEC10) },
    ];
    const send = () => batchOf(sender)(runId, items, params);
    await expect(
      disconnectDuring(
        borrowed,
        send,
        async () => (await redis.hlen(keys.events(runId))) === 5
      )
    ).rejects.toMatchObject(unknown);
    const committed = await stateOf(redis, keyPrefixOf(world));
    // A caller's resend at the same count: refused, and nothing written.
    await expect(send()).rejects.toMatchObject({
      name: 'InBandSupersededError',
    });
    expect(await stateOf(redis, keyPrefixOf(world))).toEqual(committed);
    const log = await logOf(world, runId);
    expect(log.types).toEqual([
      'run_created',
      'run_started',
      'step_started',
      'step_completed',
      'step_started',
    ]);
    expect(log.snapshot!.seqInBand).toBe(params.expectedSeqInBand + 3);
    expect((await world.steps.get(runId, 'step_b')).attempt).toBe(1);
  });

  it('never resends an out-of-band batch itself: a start is not repeated', async () => {
    const { borrowed, sender } = lostReplyFixture();
    await redis.script('LOAD', CREATE_EVENT_BATCH_SOURCE.join('\n'));
    const runId = await createRun(world, { specVersion: 8 });
    await create(runId, stepCreated('step_b', 8));
    const send = () =>
      batchOf(sender)(runId, [
        { event: stepCreated('step_a', 8) },
        { event: stepStarted('step_a', 8) },
        // Not retry-convergent: a second attempt would start it again.
        { event: stepStarted('step_b', 8) },
      ]);
    await expect(
      disconnectDuring(
        borrowed,
        send,
        async () =>
          (await redis.hget(keys.step(runId, 'step_b'), 'attempt')) === '1'
      )
    ).rejects.toMatchObject(unknown);
    // Give an internal resend, if there were one, time to land.
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect((await world.steps.get(runId, 'step_a')).attempt).toBe(1);
    expect((await world.steps.get(runId, 'step_b')).attempt).toBe(1);
    expect((await logOf(world, runId)).types).toEqual([
      'run_created',
      'run_started',
      'step_created',
      'step_created',
      'step_started',
      'step_started',
    ]);
  });
});

describe('event batch: requests refused whole', () => {
  async function refusesWhole(
    runId: string,
    items: Item[],
    params: CreateEventBatchParams | undefined,
    match: Record<string, unknown>
  ) {
    const before = await stateOf(redis, keyPrefixOf(world));
    const error = await batch(runId, items, params).then(
      () => undefined,
      (e: unknown) => e
    );
    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject(match);
    expect(await stateOf(redis, keyPrefixOf(world))).toEqual(before);
  }
  const bad = (code?: string) => ({ status: 400, ...(code && { code }) });

  it.each([
    ['run_created', event('run_created', { specVersion: SPEC10 })],
    ['run_started', event('run_started', { specVersion: SPEC10 })],
    ['run_completed', event('run_completed', { specVersion: SPEC10 })],
    ['run_failed', event('run_failed', { specVersion: SPEC10 })],
    ['run_cancelled', event('run_cancelled', { specVersion: SPEC10 })],
    [
      'hook_created',
      event('hook_created', {
        correlationId: 'hook_1',
        specVersion: SPEC10,
        eventData: { token: 'tok' },
      }),
    ],
    [
      'hook_received',
      event('hook_received', {
        correlationId: 'hook_1',
        specVersion: SPEC10,
        eventData: { payload: bytes(1) },
      }),
    ],
    [
      'hook_disposed',
      event('hook_disposed', { correlationId: 'hook_1', specVersion: SPEC10 }),
    ],
    [
      'attr_set',
      event('attr_set', {
        specVersion: SPEC10,
        eventData: { changes: [{ key: 'a', value: 'b' }] },
      }),
    ],
    [
      'rate_created',
      event('rate_created', {
        correlationId: 'rate_1',
        specVersion: SPEC10,
        eventData: { key: 'k', limit: 1, periodMs: 1000 },
      }),
    ],
    [
      'rate_acquired',
      event('rate_acquired', { correlationId: 'rate_1', specVersion: SPEC10 }),
    ],
  ] as [string, AnyEventRequest][])(
    'refuses a batch holding %s, writing nothing',
    async (_, unsupported) => {
      const runId = await createRun(world, { specVersion: SPEC10 });
      await refusesWhole(
        runId,
        [{ event: stepCreated('step_1', SPEC10) }, { event: unsupported }],
        await inBandParams(world, runId),
        bad('batch-event-unsupported')
      );
    }
  );

  it('refuses an empty batch, and one over the event bound', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const params = await inBandParams(world, runId);
    await refusesWhole(runId, [], params, bad());
    const many = (n: number) =>
      Array.from({ length: n }, (_, i) => ({
        event: stepCreated(`step_${i}`, SPEC10),
      }));
    await refusesWhole(
      runId,
      many(MAX_BATCH_EVENTS + 1),
      params,
      bad('batch-too-large')
    );
    const full = await batch(runId, many(MAX_BATCH_EVENTS), params);
    expect(full.allocated).toBe(MAX_BATCH_EVENTS);
  });

  it('takes a batch of large payloads, as its single writes are taken', async () => {
    const runId = await createRun(world, { specVersion: 8 });
    // A spec 8 suspension sends up to 16 creations with no byte bound.
    const input = new Uint8Array(3 * 1024 * 1024).fill(7);
    const { results } = await batch(
      runId,
      Array.from({ length: 16 }, (_, i) => ({
        event: stepCreated(`step_${i}`, 8, input),
      }))
    );
    expect(results.map((r) => r.status)).toEqual(Array(16).fill(200));
    const step = await world.steps.get(runId, 'step_15');
    expect((step.input as Uint8Array).byteLength).toBe(input.byteLength);
  });

  it('refuses a repeated entity below spec 9, except the born-running pair', async () => {
    const runId = await createRun(world, { specVersion: 8 });
    for (const items of [
      [stepCreated('step_s', 8), stepCreated('step_s', 8)],
      [stepCreated('step_s', 8), stepCompleted('step_s', 8)],
      [stepStarted('step_s', 8), stepCreated('step_s', 8)],
      [
        stepCreated('step_s', 8),
        stepStarted('step_s', 8),
        stepCompleted('step_s', 8),
      ],
      [
        stepCreated('step_s', 8),
        waitCreated('wait_w', 8),
        stepStarted('step_s', 8),
      ],
    ]) {
      await refusesWhole(
        runId,
        items.map((e) => ({ event: e })),
        undefined,
        bad('batch-entity-repeated')
      );
    }
    const pair = await batch(runId, [
      { event: stepCreated('step_s', 8) },
      { event: stepStarted('step_s', 8) },
    ]);
    expect(pair.results.map((r) => r.status)).toEqual([200, 200]);
    expect(pair.results[1]!.step).toMatchObject({
      status: 'running',
      attempt: 1,
    });
  });

  it('refuses a pair whose start carries the input, on every spec', async () => {
    for (const spec of [8, SPEC10]) {
      const runId = await createRun(world, { specVersion: spec });
      await refusesWhole(
        runId,
        [
          { event: stepCreated('step_p', spec) },
          { event: lazyStart('step_p', spec) },
        ],
        spec >= SPEC9 ? await inBandParams(world, runId) : undefined,
        bad('batch-entity-repeated')
      );
    }
  });

  it('refuses a batch on a legacy run, and on a missing run', async () => {
    const legacy = await createRun(world, { specVersion: 5 });
    await refusesWhole(
      legacy,
      [{ event: stepCreated('step_l', 5) }],
      undefined,
      bad('batch-run-spec-unsupported')
    );
    // Its single writes are unchanged.
    expect(
      (await create(legacy, stepCreated('step_l', 5))).event?.eventType
    ).toBe('step_created');
    await refusesWhole(
      newRunId(),
      [{ event: stepCreated('step_m', SPEC10) }],
      undefined,
      { name: 'WorkflowRunNotFoundError' }
    );
  });

  it('refuses an in-band batch without a valid expected count', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    await refusesWhole(
      runId,
      [{ event: stepCreated('step_1', SPEC10) }],
      { inBand: true },
      bad()
    );
  });
});

describe('event batch: the skipped-slot report', () => {
  it('reports what another writer appended below the block', async () => {
    const runId = await createRun(world, { specVersion: SPEC10 });
    const first = await batch(
      runId,
      [
        { event: stepCreated('step_bg', SPEC10) },
        { event: lazyStart('step_in', SPEC10) },
      ],
      await inBandParams(world, runId)
    );
    const decidedAt = eventIdToSlot(first.results[1]!.event!.eventId)!;
    // The background step's own worker starts it, out of band.
    const started = await create(runId, stepStarted('step_bg', SPEC10));
    const result = await batch(
      runId,
      [
        { event: stepCompleted('step_in', SPEC10) },
        { event: waitCreated('wait_w', SPEC10) },
      ],
      { ...(await inBandParams(world, runId)), eventCount: decidedAt }
    );
    expect(result.events).toEqual([started.event]);
    expect(result.hasMore).toBe(false);
    expect(eventIdToSlot(result.results[0]!.event!.eventId)).toBe(
      decidedAt + 2
    );
    // Decided from the current position: nothing to report.
    const none = await batch(
      runId,
      [{ event: stepCompleted('step_bg', SPEC10) }],
      {
        ...(await inBandParams(world, runId)),
        eventCount: decidedAt + 3,
      }
    );
    expect(none.events).toBeUndefined();
  });
});
