/**
 * `experimental_rateLimit()` on the Redis World (spec 10, rules 25-33): a
 * `rate_created` reserves its call's slot on its key in the create script
 * and commits the decision in its place, and a `rate_acquired` is checked
 * against the `rate_created` it names.
 *
 * Every case of `UP/packages/world-postgres/test/rate-limits.test.ts`,
 * driven the same way (the World clock is the process's `Date`, faked with
 * `vi.useFakeTimers({ toFake: ['Date'] })`), plus: each refusal leaves the
 * key's `tat`, the log, `{ seq, seqInBand }` and everything else under the
 * prefix unchanged, and every committed event equals what `events.get` and
 * `events.list` return, with `Date` fields.
 */
import {
  EntityConflictError,
  InBandSupersededError,
  TooEarlyError,
  WorkflowRunNotFoundError,
  WorkflowWorldError,
} from '@workflow/errors';
import {
  type AnyEventRequest,
  decideRateLimit,
  type Event,
  eventIdToSlot,
  MAX_RATE_PERIOD_MS,
  MAX_RATE_WAIT_MS,
  rateGraceMs,
  rateLateAdmitMaxMs,
  SPEC_VERSION_RATE_LIMITS,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest';
import type { RedisWorld } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import { createTestRedis, createTestWorld, uniquePrefix } from './helpers.js';
import {
  createOf,
  keyPrefixOf,
  logOf,
  stateOf,
  storageTestWorld,
} from './storage-helpers.js';

const redis = createTestRedis();
// A fresh World, so a fresh key prefix, per test: each starts with idle keys.
let world: RedisWorld;

beforeAll(async () => {
  await redis.connect();
});

afterAll(async () => {
  await redis.quit();
});

beforeEach(() => {
  world = storageTestWorld('rate');
});

afterEach(async () => {
  vi.useRealTimers();
  await world.close();
});

const serialized = (value: unknown) =>
  new TextEncoder().encode(JSON.stringify(value)) as never;

async function createRun(specVersion: number = SPEC_VERSION_RATE_LIMITS) {
  const created = await createOf(world)('', {
    eventType: 'run_created',
    specVersion,
    eventData: {
      deploymentId: 'dpl_rate',
      workflowName: 'rateWorkflow',
      input: serialized([]),
    },
  } as AnyEventRequest);
  const runId = created.event?.runId as string;
  await inBand(runId, { eventType: 'run_started', specVersion });
  return runId;
}

/** An in-band write carrying the run's current fence count. */
async function inBand(runId: string, data: Record<string, unknown>) {
  const page = await world.events.list({ runId });
  return createOf(world)(runId, data as AnyEventRequest, {
    inBand: true,
    expectedSeqInBand: page.snapshot?.seqInBand,
  });
}

let calls = 0;
function rateCreated(
  overrides: Record<string, unknown> = {},
  correlationId = `rate_${String(++calls).padStart(26, '0')}`
) {
  return {
    eventType: 'rate_created',
    specVersion: SPEC_VERSION_RATE_LIMITS,
    correlationId,
    eventData: {
      key: 'openai',
      limit: 1,
      periodMs: 60_000,
      expiresAt: new Date(Date.now() + 10 * 60_000),
      creatorMessageId: 'msg_1',
      ...overrides,
    },
  };
}

function wakeOf(event: Event) {
  return {
    eventType: 'rate_acquired',
    specVersion: SPEC_VERSION_RATE_LIMITS,
    correlationId: event.correlationId,
    eventData: { createdSlot: eventIdToSlot(event.eventId) },
  };
}

function committed(result: { event?: Event }): Event {
  if (!result.event) throw new Error('no event committed');
  return result.event;
}

/**
 * The returned event is the stored one (rule 5): `events.get` and
 * `events.list` give it back equal, its dates are `Date`, and it carries
 * neither the request's opt-in nor the World's private `rate` record.
 */
async function expectStored(event: Event): Promise<void> {
  const got = await world.events.get(event.runId, event.eventId);
  expect(got).toEqual(event);
  const listed = (await world.events.list({ runId: event.runId })).data.find(
    (e) => e.eventId === event.eventId
  );
  expect(listed).toEqual(event);
  const data = event.eventData as Record<string, unknown>;
  expect(data.expiresAt).toBeInstanceOf(Date);
  expect(data.acquireAt).toBeInstanceOf(Date);
  expect(data).not.toHaveProperty('allowReservedKey');
  expect(data).not.toHaveProperty('rate');
  expect(data).not.toHaveProperty('intervalUs');
}

/** `committed(await inBand(...))`, checked against the stored event. */
async function commit(
  runId: string,
  data: Record<string, unknown>
): Promise<Event> {
  const event = committed(await inBand(runId, data));
  await expectStored(event);
  return event;
}

/**
 * Runs a write that must be refused and checks it reserved nothing and
 * wrote nothing (rule 32): the key's tat, the run's log and counters, and
 * every key under the World's prefix.
 */
async function refused(
  runId: string,
  write: () => Promise<unknown>,
  expected: (new (...args: never[]) => Error) | RegExp,
  rateKey = 'openai'
): Promise<Error> {
  const prefix = keyPrefixOf(world);
  const tatKey = createKeys(prefix).rate(rateKey);
  const before = {
    tat: await redis.get(tatKey),
    log: await logOf(world, runId),
    state: await stateOf(redis, prefix),
  };
  const error = await write().then(
    () => undefined,
    (e: unknown) => e as Error
  );
  expect(error, 'expected a refusal').toBeInstanceOf(Error);
  if (expected instanceof RegExp) expect(error?.message).toMatch(expected);
  else expect(error).toBeInstanceOf(expected);
  expect(await redis.get(tatKey)).toBe(before.tat);
  const log = await logOf(world, runId);
  expect(log.slots).toEqual(before.log.slots);
  expect(log.snapshot).toEqual(before.log.snapshot);
  expect(await stateOf(redis, prefix)).toEqual(before.state);
  return error as Error;
}

describe('rate limits on the Redis World', () => {
  it('commits rate_acquired in place of a call whose slot is now', async () => {
    const runId = await createRun();
    const event = await commit(runId, rateCreated());
    expect(event.eventType).toBe('rate_acquired');
    if (event.eventType !== 'rate_acquired') return;
    expect(event.eventData).toMatchObject({ key: 'openai', limit: 1 });
    expect(event.eventData.acquireAt!.getTime()).toBeLessThanOrEqual(
      event.createdAt.getTime()
    );
  });

  it('commits rate_created with acquireAt for a call that has to wait', async () => {
    const runId = await createRun();
    const first = await commit(runId, rateCreated());
    const second = await commit(runId, rateCreated());
    expect(second.eventType).toBe('rate_created');
    if (first.eventType !== 'rate_acquired') throw new Error('not granted');
    if (second.eventType !== 'rate_created') return;
    // One per minute: exactly one interval after the first slot.
    expect(
      second.eventData.acquireAt!.getTime() -
        first.eventData.acquireAt!.getTime()
    ).toBeGreaterThanOrEqual(60_000 - 1);
    // Kept, so the creating message arms the wait's timer.
    expect(second.eventData.creatorMessageId).toBe('msg_1');
  });

  it('commits rate_failed past the deadline, and reserves nothing', async () => {
    const runId = await createRun();
    await commit(runId, rateCreated());
    const tatKey = createKeys(keyPrefixOf(world)).rate('openai');
    const tat = await redis.get(tatKey);
    const failed = await commit(
      runId,
      rateCreated({ expiresAt: new Date(Date.now() + 30_000) })
    );
    expect(failed.eventType).toBe('rate_failed');
    if (failed.eventType === 'rate_failed') {
      expect(failed.eventData.reason).toBe('max_wait');
    }
    expect(await redis.get(tatKey)).toBe(tat);
    // The next call still gets the slot the failed one would have had.
    const next = await commit(runId, rateCreated());
    if (next.eventType !== 'rate_created' || failed.eventType !== 'rate_failed')
      throw new Error('unexpected');
    expect(next.eventData.acquireAt).toEqual(failed.eventData.acquireAt);
  });

  it('caps a far-future deadline at 30 days, and records the capped one', async () => {
    const runId = await createRun();
    const before = Date.now();
    const event = await commit(
      runId,
      rateCreated({ expiresAt: new Date(8.64e15) })
    );
    if (event.eventType !== 'rate_acquired') throw new Error('not granted');
    const expiresAt = event.eventData.expiresAt!.getTime();
    expect(expiresAt).toBeGreaterThanOrEqual(before + MAX_RATE_WAIT_MS);
    expect(expiresAt).toBeLessThanOrEqual(Date.now() + MAX_RATE_WAIT_MS);
  });

  it('shares a key across runs', async () => {
    const a = await createRun();
    const b = await createRun();
    expect((await commit(a, rateCreated())).eventType).toBe('rate_acquired');
    expect((await commit(b, rateCreated())).eventType).toBe('rate_created');
    // Another key is not affected.
    expect((await commit(b, rateCreated({ key: 'anthropic' }))).eventType).toBe(
      'rate_acquired'
    );
  });

  it('accepts rate_acquired once, after acquireAt, for its own rate_created', async () => {
    // The World's clock, held still between the writes and then moved past
    // the slot, so a slow machine cannot turn the wait into a grant.
    vi.useFakeTimers({ toFake: ['Date'] });
    const runId = await createRun();
    await commit(runId, rateCreated());
    const waiting = await commit(runId, rateCreated());
    if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
    const createdSlot = eventIdToSlot(waiting.eventId) as number;
    const acquired = wakeOf(waiting);

    const early = await refused(
      runId,
      () => inBand(runId, acquired),
      TooEarlyError
    );
    const waitMs = waiting.eventData.acquireAt!.getTime() - Date.now();
    expect(early).toMatchObject({ retryAfter: Math.ceil(waitMs / 1000) });
    expect(early.message).toBe(
      `Cannot acquire ${waiting.correlationId} before ${waiting.eventData.acquireAt!.toISOString()}`
    );
    await refused(
      runId,
      () => inBand(runId, { ...acquired, correlationId: 'rate_other' }),
      EntityConflictError
    );
    await refused(
      runId,
      () => inBand(runId, { ...acquired, eventData: { createdSlot: 1 } }),
      EntityConflictError
    );

    vi.setSystemTime(waiting.eventData.acquireAt!.getTime());
    const done = await commit(runId, acquired);
    expect(done.eventType).toBe('rate_acquired');
    if (done.eventType !== 'rate_acquired') return;
    // The recorded acquireAt, never one the request carried.
    expect(done.eventData.acquireAt).toEqual(waiting.eventData.acquireAt);
    expect(done.eventData.createdSlot).toBe(createdSlot);
    expect(done.eventData).not.toHaveProperty('creatorMessageId');
    expect(done.eventData).not.toHaveProperty('lateWakes');

    await refused(runId, () => inBand(runId, acquired), EntityConflictError);
  });

  it('admits a burst at once on an idle key, then one per interval', async () => {
    const runId = await createRun();
    // 3 per minute with a full burst: three at once, then 20 s apart.
    const call = { key: 'bursty', limit: 3, burst: 3 };
    const events = [];
    for (let i = 0; i < 4; i++) {
      events.push(await commit(runId, rateCreated(call)));
    }
    expect(events.map((e) => e.eventType)).toEqual([
      'rate_acquired',
      'rate_acquired',
      'rate_acquired',
      'rate_created',
    ]);
    const [first, , , fourth] = events;
    if (first?.eventType !== 'rate_acquired') throw new Error('unexpected');
    if (fourth?.eventType !== 'rate_created') throw new Error('unexpected');
    // Recorded, so a re-reservation allows the same burst.
    expect(first.eventData.burst).toBe(3);
    expect(
      fourth.eventData.acquireAt!.getTime() -
        first.eventData.acquireAt!.getTime()
    ).toBeGreaterThanOrEqual(20_000 - 1);
  });

  it('admits a burst larger than the limit, and refuses one past a day', async () => {
    const runId = await createRun();
    // 1 per minute, a burst of 5: five at once, then one per minute.
    const first = [];
    for (let i = 0; i < 6; i++)
      first.push(await commit(runId, rateCreated({ key: 'saved', burst: 5 })));
    expect(first.slice(0, 5).map((event) => event.eventType)).toEqual(
      Array(5).fill('rate_acquired')
    );
    expect(first[5]!.eventType).toBe('rate_created');
    await refused(
      runId,
      () => inBand(runId, rateCreated({ burst: 0 })),
      /burst must be a whole number/
    );
    // 1 per minute saves up at most a day: a burst of 1 + 24 * 60.
    await refused(
      runId,
      () => inBand(runId, rateCreated({ burst: 1 + 24 * 60 + 1 })),
      /more than 24 hours/
    );
  });

  it('keeps the burst when it reserves a late wake again', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const runId = await createRun();
    // 2 per minute with a burst of 2: two at once, then 30 s apart.
    const call = { key: 'bursty-late', limit: 2, burst: 2 };
    await commit(runId, rateCreated(call));
    await commit(runId, rateCreated(call));
    const waiting = await commit(runId, rateCreated(call));
    if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
    vi.setSystemTime(
      waiting.eventData.acquireAt!.getTime() + rateGraceMs(60_000) + 1
    );
    const late = await commit(runId, wakeOf(waiting));
    expect(late.eventData).toMatchObject({ burst: 2, lateWakes: 1 });
  });

  it('reserves a call again when it wakes past its grace window', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const runId = await createRun();
    await commit(runId, rateCreated());
    const waiting = await commit(runId, rateCreated());
    if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
    const slot = waiting.eventData.acquireAt!.getTime();
    const acquired = wakeOf(waiting);

    // Overslept, and meanwhile a third call took the key's next slot.
    vi.setSystemTime(slot + rateGraceMs(60_000) + 1);
    const third = await commit(runId, rateCreated());
    expect(third.eventType).toBe('rate_created');

    const late = await commit(runId, acquired);
    expect(late.eventType).toBe('rate_created');
    expect(late.correlationId).toBe(waiting.correlationId);
    if (late.eventType !== 'rate_created' || third.eventType !== 'rate_created')
      throw new Error('unexpected');
    // Behind the third call, not next to it.
    expect(late.eventData.acquireAt!.getTime()).toBe(
      third.eventData.acquireAt!.getTime() + 60_000
    );
    // The old rate_created is settled; the new one is the call's.
    await refused(runId, () => inBand(runId, acquired), EntityConflictError);
    expect(late.eventData.lateWakes).toBe(1);
    // It keeps its creator message, so that delivery arms the new timer.
    expect(late.eventData.creatorMessageId).toBe('msg_1');
  });

  /**
   * Takes one call through two late wakes, each reserved again behind
   * another call, and returns its third rate_created and how to wake it.
   */
  async function lateTwice(expiresAt: Date) {
    vi.useFakeTimers({ toFake: ['Date'] });
    const runId = await createRun();
    await commit(runId, rateCreated());
    let waiting = await commit(runId, rateCreated({ expiresAt }));
    for (const lateWakes of [1, 2]) {
      if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
      vi.setSystemTime(
        waiting.eventData.acquireAt!.getTime() +
          rateGraceMs(60_000, lateWakes - 1) +
          1
      );
      await commit(runId, rateCreated());
      waiting = await commit(runId, wakeOf(waiting));
      if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
      expect(waiting.eventData.lateWakes).toBe(lateWakes);
    }
    if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
    return { runId, waiting, acquired: wakeOf(waiting) };
  }

  it('lets a call late on every wake through at its largest grace', async () => {
    const { runId, waiting, acquired } = await lateTwice(
      new Date(Date.now() + 60 * 60_000)
    );
    const slot = waiting.eventData.acquireAt!.getTime();
    vi.setSystemTime(slot + rateGraceMs(60_000, 2) + 1);
    const through = await commit(runId, acquired);
    expect(through.eventType).toBe('rate_acquired');
    if (through.eventType !== 'rate_acquired') return;
    expect(through.eventData.acquireAt!.getTime()).toBe(slot);
  });

  it('reserves it again past the ceiling, keeping the count at its largest', async () => {
    const { runId, waiting, acquired } = await lateTwice(
      new Date(Date.now() + 60 * 60_000)
    );
    vi.setSystemTime(
      waiting.eventData.acquireAt!.getTime() + rateLateAdmitMaxMs(60_000) + 1
    );
    // Another call takes the key's slot, so the call waits behind it.
    await commit(runId, rateCreated());
    const again = await commit(runId, acquired);
    if (again.eventType !== 'rate_created') throw new Error('not waiting');
    expect(again.eventData.lateWakes).toBe(2);
  });

  it('fails a late admission past the call deadline', async () => {
    // The two re-reservations put its slot about 300 s out; the third wake
    // is 24 s after that. A deadline in between lets it be reserved, but not
    // go ahead.
    const { runId, waiting, acquired } = await lateTwice(
      new Date(Date.now() + 310_000)
    );
    const slot = waiting.eventData.acquireAt!.getTime();
    expect(slot).toBeLessThanOrEqual(waiting.eventData.expiresAt.getTime());
    vi.setSystemTime(slot + rateGraceMs(60_000, 2) + 1);
    const tatKey = createKeys(keyPrefixOf(world)).rate('openai');
    const tat = await redis.get(tatKey);
    const failed = await commit(runId, acquired);
    expect(failed.eventType).toBe('rate_failed');
    expect(failed.eventData).toMatchObject({
      reason: 'max_wait',
      lateWakes: 2,
      acquireAt: new Date(slot),
    });
    expect(await redis.get(tatKey)).toBe(tat);
  });

  it('refuses rate events it may not decide', async () => {
    const spec9 = await createRun(SPEC_VERSION_SINGLE_ORCHESTRATOR);
    await refused(spec9, () => inBand(spec9, rateCreated()), /spec version/);

    const runId = await createRun();
    await refused(
      runId,
      () => createOf(world)(runId, rateCreated() as AnyEventRequest),
      /in-band/
    );
    await refused(
      runId,
      () =>
        inBand(runId, {
          eventType: 'rate_failed',
          specVersion: SPEC_VERSION_RATE_LIMITS,
          correlationId: 'rate_x',
          eventData: {},
        }),
      WorkflowWorldError
    );
    await refused(
      runId,
      () => inBand(runId, rateCreated({ key: '' })),
      /non-empty/,
      ''
    );
    // None of those reserved anything.
    expect((await commit(runId, rateCreated())).eventType).toBe(
      'rate_acquired'
    );
  });

  it('reserves nothing for a finished run', async () => {
    const runId = await createRun();
    await inBand(runId, {
      eventType: 'run_completed',
      specVersion: SPEC_VERSION_RATE_LIMITS,
      eventData: { output: serialized(null) },
    });
    await refused(
      runId,
      () => inBand(runId, rateCreated()),
      EntityConflictError
    );
    const other = await createRun();
    expect((await commit(other, rateCreated())).eventType).toBe(
      'rate_acquired'
    );
  });

  it('refuses a second rate_created for a call, reserving nothing', async () => {
    const runId = await createRun();
    const first = await commit(runId, rateCreated({}, 'rate_DUP'));
    expect(first.eventType).toBe('rate_acquired');
    await refused(
      runId,
      () => inBand(runId, rateCreated({}, 'rate_DUP')),
      EntityConflictError
    );
    // The key's next slot is one interval after the first call's, not two.
    const next = await commit(runId, rateCreated());
    if (
      next.eventType !== 'rate_created' ||
      first.eventType !== 'rate_acquired'
    )
      throw new Error('not waiting');
    expect(
      next.eventData.acquireAt!.getTime() - first.eventData.acquireAt!.getTime()
    ).toBeLessThan(60_000 + 1_000);
  });

  it('refuses a late rate_acquired on a cancelled run, reserving nothing', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const runId = await createRun();
    await commit(runId, rateCreated());
    const waiting = await commit(runId, rateCreated());
    if (waiting.eventType !== 'rate_created') throw new Error('not waiting');
    const slot = waiting.eventData.acquireAt!.getTime();
    // Cancelled out of band, so the in-band fence does not stop the wake.
    await createOf(world)(runId, {
      eventType: 'run_cancelled',
      specVersion: SPEC_VERSION_RATE_LIMITS,
    } as AnyEventRequest);
    vi.setSystemTime(slot + rateGraceMs(60_000) + 1);
    await refused(
      runId,
      () => inBand(runId, wakeOf(waiting)),
      EntityConflictError
    );
    // Another run gets the slot right after the cancelled call's (which it
    // still holds), not one more interval later.
    const other = await createRun();
    const next = await commit(other, rateCreated());
    if (next.eventType !== 'rate_created') throw new Error('not waiting');
    expect(next.eventData.acquireAt!.getTime()).toBe(slot + 60_000);
  });

  it('refuses a reserved $ key unless the call opts in', async () => {
    const runId = await createRun();
    await refused(
      runId,
      () => inBand(runId, rateCreated({ key: '$sdk.internal' })),
      /reserved prefix/,
      '$sdk.internal'
    );
    const allowed = await commit(
      runId,
      rateCreated({ key: '$sdk.internal', allowReservedKey: true })
    );
    expect(allowed.eventType).toBe('rate_acquired');
    // The opt-in is the request's, not part of the committed call.
    expect(allowed.eventData).not.toHaveProperty('allowReservedKey');
  });

  describe('one key used with different settings', () => {
    const slotOf = (event: Event) => {
      if (event.eventType === 'rate_failed') throw new Error('failed');
      return (event.eventData as { acquireAt: Date }).acquireAt.getTime();
    };

    it('a new limit applies after the slots already reserved at the old one', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      const runId = await createRun();
      // The old deployment: one per minute. Two calls hold the next minute.
      const a = await commit(runId, rateCreated({ key: 'changed' }));
      const b = await commit(runId, rateCreated({ key: 'changed' }));
      expect(slotOf(b) - slotOf(a)).toBe(60_000);
      // The new deployment raises it to one per second. Its first call still
      // waits behind the old call's interval; after that, one per second.
      const c = await commit(runId, rateCreated({ key: 'changed', limit: 60 }));
      const d = await commit(runId, rateCreated({ key: 'changed', limit: 60 }));
      expect(slotOf(c) - slotOf(a)).toBe(120_000);
      expect(slotOf(d) - slotOf(c)).toBe(1_000);
    });

    it('a call with a longer interval holds the key for every call after it', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      const runId = await createRun();
      // Two call sites share a key: one at 60 per minute, one at 1 per day.
      const fast = { key: 'shared', limit: 60, periodMs: 60_000 };
      const daily = { key: 'shared', limit: 1, periodMs: 24 * 60 * 60_000 };
      const x = await commit(runId, rateCreated(fast));
      // The daily call only waits out the fast call's 1-second interval...
      const y = await commit(runId, rateCreated(daily));
      expect(slotOf(y) - slotOf(x)).toBe(1_000);
      // ...but takes a whole day of the key: the next fast call waits a day.
      const z = await commit(
        runId,
        rateCreated({
          ...fast,
          expiresAt: new Date(Date.now() + 2 * 86_400_000),
        })
      );
      expect(slotOf(z) - slotOf(y)).toBe(24 * 60 * 60_000);
      // With a maxWait shorter than that, it fails instead, reserving nothing.
      const impatient = await commit(
        runId,
        rateCreated({ ...fast, expiresAt: new Date(Date.now() + 60_000) })
      );
      expect(impatient.eventType).toBe('rate_failed');
    });

    it('a bursting call can go ahead of calls already waiting without one', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      const runId = await createRun();
      const plain = { key: 'mixed', limit: 10, periodMs: 1_000 };
      // Five calls without a burst: one now, four waiting 100 ms apart.
      const queued = [];
      for (let i = 0; i < 5; i++)
        queued.push(await commit(runId, rateCreated(plain)));
      expect(queued[4]!.eventType).toBe('rate_created');
      // A call with a burst of 10 on the same key goes ahead at once.
      const bursting = await commit(
        runId,
        rateCreated({ ...plain, burst: 10 })
      );
      expect(bursting.eventType).toBe('rate_acquired');
      expect(slotOf(bursting)).toBeLessThan(slotOf(queued[4]!));
    });
  });

  it('gives concurrent calls on one key from different runs distinct slots, at least one interval apart', async () => {
    const runs = await Promise.all(
      Array.from({ length: 12 }, () => createRun())
    );
    // 10 per second: T = 100 ms. Every write in flight at once, each on
    // its own run (so its own fence), all on one key.
    const results = await Promise.all(
      runs.map((runId) =>
        inBand(runId, rateCreated({ key: 'raced', limit: 10, periodMs: 1_000 }))
      )
    );
    const slots = results
      .map((result) => {
        const event = committed(result);
        if (event.eventType === 'rate_failed') throw new Error('failed');
        return (event.eventData as { acquireAt: Date }).acquireAt.getTime();
      })
      .sort((a, b) => a - b);
    expect(new Set(slots).size).toBe(runs.length);
    // Never closer than one interval: the key never over-admits, however
    // the writers interleave.
    for (let i = 1; i < slots.length; i++) {
      expect(slots[i]! - slots[i - 1]!).toBeGreaterThanOrEqual(100);
    }
  }, 60_000);

  it('declares rateLimits, and mints spec 10 by default', async () => {
    const previous = process.env.WORKFLOW_SPEC_VERSION;
    delete process.env.WORKFLOW_SPEC_VERSION;
    const fresh = createTestWorld();
    try {
      expect(fresh.capabilities?.rateLimits).toBe(true);
      expect(fresh.capabilities?.rateEventsInBatch).toBeUndefined();
      expect(fresh.specVersion).toBe(SPEC_VERSION_RATE_LIMITS);
    } finally {
      await fresh.close();
      if (previous === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
      else process.env.WORKFLOW_SPEC_VERSION = previous;
    }
  });
});

describe('rate limits on Redis: storage details', () => {
  it('stores tat to the microsecond and dates to the millisecond', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(1_765_000_000_123);
    const runId = await createRun();
    const tatKey = createKeys(keyPrefixOf(world)).rate('exact');
    // 7 per second: an interval of 142857.142... ms, rounded up to 142858 µs.
    const call = { key: 'exact', limit: 7, periodMs: 1_000 };
    const expiresAt = new Date(Date.now() + 123_457);
    const first = await commit(runId, rateCreated({ ...call, expiresAt }));
    const nowUs = Date.now() * 1000;
    let expected = decideRateLimit({
      tatUs: undefined,
      intervalUs: 142_858,
      nowUs,
      deadlineUs: expiresAt.getTime() * 1000,
    });
    if (expected.status !== 'reserved') throw new Error('unexpected');
    expect(await redis.get(tatKey)).toBe(String(expected.tatUs));
    expect(first.eventData).toMatchObject({ expiresAt });
    const second = await commit(runId, rateCreated({ ...call, expiresAt }));
    expected = decideRateLimit({
      tatUs: expected.tatUs,
      intervalUs: 142_858,
      nowUs,
      deadlineUs: expiresAt.getTime() * 1000,
    });
    if (expected.status !== 'reserved') throw new Error('unexpected');
    expect(await redis.get(tatKey)).toBe(String(expected.tatUs));
    expect(second.eventType).toBe('rate_created');
    expect(second.eventData).toMatchObject({
      acquireAt: new Date(Math.ceil(expected.acquireAtUs / 1000)),
    });
    // The tat outlives its slot by a day (garbage collection only), counted
    // from the World clock's now: this one is a year behind Redis's clock.
    const ttl = await redis.pttl(tatKey);
    expect(ttl).toBeGreaterThan(MAX_RATE_PERIOD_MS - 60_000);
    expect(ttl).toBeLessThanOrEqual(
      Math.ceil(expected.tatUs / 1000) - Date.now() + MAX_RATE_PERIOD_MS
    );
  });

  it('keeps every digit of a 16-digit limit', async () => {
    const runId = await createRun();
    const limit = Number.MAX_SAFE_INTEGER;
    const event = await commit(runId, rateCreated({ key: 'huge', limit }));
    expect(event.eventData).toMatchObject({ limit });
  });

  it('advances seq and seqInBand by one, and stores no blob', async () => {
    const runId = await createRun();
    const before = await logOf(world, runId);
    const event = await commit(runId, rateCreated());
    const after = await logOf(world, runId);
    expect(after.snapshot).toEqual({
      seq: (before.snapshot?.seq ?? 0) + 1,
      seqInBand: (before.snapshot?.seqInBand ?? 0) + 1,
    });
    const keys = createKeys(keyPrefixOf(world));
    const slot = String(eventIdToSlot(event.eventId));
    expect(await redis.hexists(keys.eventData(runId), slot)).toBe(0);
    expect(
      await redis.lrange(keys.correlation(runId, event.correlationId!), 0, -1)
    ).toEqual([slot]);
  });

  it('checks the fence and the run before the request (rule 25)', async () => {
    const runId = await createRun();
    // rate_failed: refused at once, even on a missing run or a stale fence.
    for (const target of [runId, 'wrun_01KMISSINGRUN0000000000000']) {
      await refused(
        target,
        () =>
          createOf(world)(
            target,
            {
              ...rateCreated(),
              eventType: 'rate_failed',
            } as unknown as AnyEventRequest,
            { inBand: true, expectedSeqInBand: 999 }
          ),
        /rate_failed is written only by the World/
      );
    }
    // A stale fence wins over a request that is itself invalid.
    await refused(
      runId,
      () =>
        createOf(world)(runId, rateCreated({ key: '' }) as AnyEventRequest, {
          inBand: true,
          expectedSeqInBand: 999,
        }),
      InBandSupersededError
    );
    // A missing run wins over the request.
    const missing = 'wrun_01KMISSINGRUN0000000000000';
    await refused(
      missing,
      () =>
        createOf(world)(missing, rateCreated({ key: '' }) as AnyEventRequest, {
          inBand: true,
          expectedSeqInBand: 1,
        }),
      WorkflowRunNotFoundError
    );
    // Spec and in-band win over the request's shape.
    const spec9 = await createRun(SPEC_VERSION_SINGLE_ORCHESTRATOR);
    await refused(
      spec9,
      () => inBand(spec9, rateCreated({ key: '' })),
      /spec version 10 or later/
    );
    await refused(
      runId,
      () => createOf(world)(runId, rateCreated({ key: '' }) as AnyEventRequest),
      /written only by the run's orchestrator \(in-band\)/
    );
    // A bad createdSlot, a bad expiresAt.
    for (const createdSlot of [0, -1, 1.5, '2', undefined]) {
      const error = await refused(
        runId,
        () =>
          inBand(runId, {
            eventType: 'rate_acquired',
            specVersion: SPEC_VERSION_RATE_LIMITS,
            correlationId: 'rate_bad',
            eventData: { createdSlot },
          }),
        /createdSlot as a positive integer/
      );
      expect(error).toMatchObject({ status: 400 });
    }
    await refused(
      runId,
      () => inBand(runId, rateCreated({ expiresAt: 'not a date' })),
      /expiresAt as a date/
    );
  });

  it('shares nothing between key prefixes', async () => {
    const other = createTestWorld({ keyPrefix: uniquePrefix('rate-other') });
    try {
      const runId = await createRun();
      expect((await commit(runId, rateCreated())).eventType).toBe(
        'rate_acquired'
      );
      const otherRun = await (async () => {
        const created = await createOf(other)('', {
          eventType: 'run_created',
          specVersion: SPEC_VERSION_RATE_LIMITS,
          eventData: {
            deploymentId: 'dpl_rate',
            workflowName: 'rateWorkflow',
            input: serialized([]),
          },
        } as AnyEventRequest);
        const id = created.event?.runId as string;
        await createOf(other)(
          id,
          {
            eventType: 'run_started',
            specVersion: SPEC_VERSION_RATE_LIMITS,
          } as AnyEventRequest,
          { inBand: true, expectedSeqInBand: 1 }
        );
        return id;
      })();
      const page = await other.events.list({ runId: otherRun });
      const result = await createOf(other)(
        otherRun,
        rateCreated() as AnyEventRequest,
        { inBand: true, expectedSeqInBand: page.snapshot?.seqInBand }
      );
      expect(result.event?.eventType).toBe('rate_acquired');
    } finally {
      await other.close();
    }
  });
});
