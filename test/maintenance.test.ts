import { HookNotFoundError } from '@workflow/errors';
import {
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import { ulid } from 'ulid';
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  inject,
  it,
  vi,
} from 'vitest';
import { resolveConfig } from '../src/config.js';
import type { WorldContext } from '../src/context.js';
import type { RedisWorld } from '../src/index.js';
import { createKeys, type Keys } from '../src/keys.js';
import {
  HOOK_LIST_SCAN_LIMIT,
  HOOK_READS_SOURCE,
  MAINTENANCE_PAGE_LIMIT,
  RUN_FINISH_RELEASE_LIMIT,
} from '../src/lua/hooks.js';
import {
  createMaintenance,
  type Maintenance,
  type MaintenancePage,
  type MaintenanceTurn,
} from '../src/maintenance.js';
import {
  createConnections,
  evalScript,
  luaScript,
  unwrapReply,
} from '../src/redis.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import { held, QUEUE, recordDeliveries, until } from './queue-helpers.js';
import {
  type CreateAny,
  createOf,
  createRun,
  event,
  expectRefusal,
  keyPrefixOf,
  storageTestWorld,
} from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const SPEC8 = SPEC_VERSION_CURRENT;
const HOUR_MS = 60 * 60 * 1000;
const HOOK_READS = luaScript('hooks.read', ...HOOK_READS_SOURCE);

/**
 * The World clock (`ctx.now()`, the process's `Date.now()`) runs `offset`
 * ahead of real time; Redis time, which queue leases use, does not move.
 */
let offset = 0;
const realNow = Date.now.bind(Date);
vi.spyOn(Date, 'now').mockImplementation(() => realNow() + offset);

const redis = createTestRedis();
const worlds: RedisWorld[] = [];
const reapers: { close(): Promise<void> }[] = [];

afterEach(async () => {
  offset = 0;
  await Promise.all(reapers.splice(0).map((r) => r.close()));
  await Promise.all(worlds.splice(0).map((w) => w.close()));
});

afterAll(async () => {
  vi.restoreAllMocks();
  await redis.quit();
});

function world(keyPrefix: string, options = {}): RedisWorld {
  const w = createTestWorld({ keyPrefix, pollIntervalMs: 50, ...options });
  worlds.push(w);
  return w;
}

/**
 * A maintenance instance with its own connection: one reaper process. Its
 * clock runs `ahead` of the shared one, so queue writes (whose receipts
 * check the process clock against Redis) can keep real time.
 */
function reaper(
  keyPrefix: string,
  ahead = 0
): Maintenance & { ctx: WorldContext } {
  const config = resolveConfig({ url: inject('redisUrl'), keyPrefix });
  const connections = createConnections(config);
  const ctx: WorldContext = {
    config,
    redis: connections.redis,
    keys: createKeys(keyPrefix),
    signals: connections.signals,
    now: () => Date.now() + ahead,
  };
  const maintenance = createMaintenance(ctx);
  const handle = {
    ...maintenance,
    ctx,
    async close() {
      await maintenance.close();
      await connections.close();
    },
  };
  reapers.push(handle);
  return handle;
}

/** Turns until idle; every page must respect the page bound. */
async function drain(
  turn: () => Promise<MaintenanceTurn>,
  pages: MaintenancePage[] = []
): Promise<MaintenancePage[]> {
  for (let i = 0; i < 10_000; i++) {
    const result = await turn();
    pages.push(...result.pages);
    for (const page of result.pages) {
      expect(page.examined).toBeLessThanOrEqual(MAINTENANCE_PAGE_LIMIT);
    }
    if (result.status === 'idle') return pages;
    if (result.status === 'stopped') throw new Error('stopped');
  }
  throw new Error('maintenance never went idle');
}

const newToken = () => `tok-${ulid()}`;

async function hook(
  create: CreateAny,
  runId: string,
  hookId: string,
  extra: Record<string, unknown> = {},
  specVersion = SPEC9
) {
  const token = newToken();
  const result = await create(
    runId,
    event('hook_created', {
      correlationId: hookId,
      specVersion,
      eventData: { token, ...extra },
    })
  );
  expect(result.event?.eventType).toBe('hook_created');
  return { hookId, token };
}

async function finish(create: CreateAny, runId: string, specVersion = SPEC9) {
  await create(runId, event('run_completed', { specVersion, eventData: {} }));
}

/** `count` runs of `perRun` hooks each, retained for `retentionMs`, finished. */
async function seedRetained(
  w: RedisWorld,
  count: number,
  perRun: number,
  retentionMs: number
) {
  const create = createOf(w);
  const runIds: string[] = [];
  const tokens: string[] = [];
  const tokenRetentionUntil = new Date(Date.now() + retentionMs);
  for (let r = 0; r < count; r++) {
    const runId = await createRun(w);
    runIds.push(runId);
    const hooks = await Promise.all(
      Array.from({ length: perRun }, () =>
        hook(create, runId, `hook_${ulid()}`, { tokenRetentionUntil })
      )
    );
    tokens.push(...hooks.map((h) => h.token));
  }
  await Promise.all(runIds.map((runId) => finish(create, runId)));
  return { runIds, tokens };
}

/** Every page of a raw list script call: its examined count and rows. */
async function rawListPass(
  keys: Keys,
  options: { runId?: string; desc?: boolean; limit: number }
) {
  const calls: { examined: number; rows: string[]; hasMore: boolean }[] = [];
  let cursor: string | undefined;
  for (;;) {
    const reply = unwrapReply(
      HOOK_READS,
      await evalScript(
        redis,
        HOOK_READS,
        [],
        [
          keys.prefix,
          JSON.stringify({
            op: 'list',
            nowMs: Date.now(),
            runId: options.runId,
            cursor,
            limit: options.limit,
            desc: options.desc === true,
          }),
        ]
      )
    );
    const rows: string[] = [];
    for (let i = 3; i < reply.length; i += 3) rows.push(String(reply[i + 1]));
    const hasMore = Number(reply[0]) === 1;
    calls.push({ examined: Number(reply[2]), rows, hasMore });
    if (!hasMore) return calls;
    expect(String(reply[1])).not.toBe(cursor ?? '');
    cursor = String(reply[1]);
  }
}

/** Every hook id a list returns, following cursors as the CLI does. */
async function listAll(
  w: RedisWorld,
  params: { runId?: string; sortOrder?: 'asc' | 'desc'; limit?: number }
) {
  const ids: string[] = [];
  const cursors = new Set<string>();
  let emptyPages = 0;
  let cursor: string | undefined;
  for (;;) {
    const page = await w.hooks.list({
      runId: params.runId,
      pagination: { cursor, limit: params.limit, sortOrder: params.sortOrder },
    });
    ids.push(...page.data.map((h) => h.hookId));
    if (page.data.length === 0 && page.hasMore) emptyPages++;
    if (!page.hasMore) return { ids, emptyPages };
    // @workflow/cli's fetchAllPages refuses a missing or repeated cursor.
    expect(page.cursor).toBeTruthy();
    expect(cursors.has(page.cursor!)).toBe(false);
    cursors.add(page.cursor!);
    cursor = page.cursor!;
  }
}

async function count(key: string, type: 'zset' | 'set' = 'zset') {
  return type === 'zset' ? redis.zcard(key) : redis.scard(key);
}

async function countKeys(pattern: string) {
  let n = 0;
  let cursor = '0';
  do {
    const [next, found] = await redis.scan(
      cursor,
      'MATCH',
      pattern,
      'COUNT',
      1000
    );
    cursor = next;
    n += found.length;
  } while (cursor !== '0');
  return n;
}

describe('10,000 expired retained hooks', () => {
  const keyPrefix = uniquePrefix('maint10k');
  const keys = createKeys(keyPrefix);
  const live = { low: 'hook_!low', high: 'hook_~high' };
  let seeded: { runIds: string[]; tokens: string[] };

  beforeAll(async () => {
    const w = world(keyPrefix);
    seeded = await seedRetained(w, 100, 100, HOUR_MS);
    // Live hooks at both ends of the global index.
    const active = await createRun(w);
    await hook(createOf(w), active, live.low);
    await hook(createOf(w), active, live.high);
  }, 300_000);

  it('a finish releases one bounded page and indexes its retained hooks', async () => {
    expect(await count(keys.hookExpiry())).toBe(10_000);
    expect(await count(keys.runCleanups())).toBe(0);
    expect(await count(keys.hooks())).toBe(10_002);
    // Retained: readable, and the token still conflicts.
    const w = world(keyPrefix);
    const sample = await w.hooks.getByToken(seeded.tokens[0]!);
    expect(sample.runId).toBe(seeded.runIds[0]);
  });

  it('every list script examines a bounded number of ids, and pages reach both live hooks exactly once', async () => {
    offset = 2 * HOUR_MS;
    const w = world(keyPrefix);
    for (const desc of [false, true]) {
      const calls = await rawListPass(keys, { limit: 1, desc });
      for (const call of calls) {
        expect(call.examined).toBeLessThanOrEqual(HOOK_LIST_SCAN_LIMIT);
      }
      // Every indexed id is examined once across the pass.
      expect(calls.reduce((sum, c) => sum + c.examined, 0)).toBe(10_002);
      expect(calls.flatMap((c) => c.rows)).toEqual(
        desc ? [live.high, live.low] : [live.low, live.high]
      );
    }
    const first = await w.hooks.list({ pagination: { limit: 1 } });
    expect(first.data.map((h) => h.hookId)).toEqual([live.low]);
    expect(first.hasMore).toBe(true);
    for (const sortOrder of ['asc', 'desc'] as const) {
      const { ids, emptyPages } = await listAll(w, { sortOrder, limit: 1 });
      expect(ids).toEqual(
        sortOrder === 'asc' ? [live.low, live.high] : [live.high, live.low]
      );
      expect(emptyPages).toBe(0);
    }
    // Expired: unreadable at once, and the token free for another run.
    await expect(w.hooks.getByToken(seeded.tokens[0]!)).rejects.toSatisfy(
      HookNotFoundError.is
    );
  });

  it('a consuming process reclaims every expired reference without other traffic', async () => {
    offset = 2 * HOUR_MS;
    const consumer = world(keyPrefix);
    await consumer.start();
    await until(
      () => count(keys.hookExpiry()),
      (n) => n === 0,
      60_000
    );
    expect(await redis.zrange(keys.hooks(), 0, -1)).toEqual([
      live.low,
      live.high,
    ]);
    expect(await countKeys(`${keyPrefix}:hook-token:*`)).toBe(2);
    expect(await countKeys(`${keyPrefix}:hook-id:*`)).toBe(2);
    for (const runId of seeded.runIds.slice(0, 5)) {
      expect(await count(keys.runHooks(runId))).toBe(0);
    }
    const page = await consumer.hooks.list({ pagination: { limit: 10 } });
    expect(page.data.map((h) => h.hookId)).toEqual([live.low, live.high]);
    expect(page.hasMore).toBe(false);
  });
});

describe('a finishing run with many waits and hooks', () => {
  it('releases at most one page at its finish, answers as released at once, and maintenance finishes the rest', async () => {
    const w = storageTestWorld('maintwaits');
    worlds.push(w);
    const keys = createKeys(keyPrefixOf(w));
    const create = createOf(w);
    const runId = await createRun(w, { specVersion: SPEC8 });
    const waitIds = Array.from({ length: 3000 }, () => `wait_${ulid()}`);
    await Promise.all(
      waitIds.map((waitId) =>
        create(
          runId,
          event('wait_created', {
            correlationId: waitId,
            specVersion: SPEC8,
            eventData: { resumeAt: new Date() },
          })
        )
      )
    );
    const plain = await Promise.all(
      Array.from({ length: 300 }, () =>
        hook(create, runId, `hook_${ulid()}`, {}, SPEC8)
      )
    );
    const retainedUntil = new Date(Date.now() + HOUR_MS);
    const retained = await Promise.all(
      Array.from({ length: 50 }, () =>
        hook(
          create,
          runId,
          `hook_${ulid()}`,
          { tokenRetentionUntil: retainedUntil },
          SPEC8
        )
      )
    );
    await finish(create, runId, SPEC8);

    // The finish released exactly one page, waits first, and queued the rest.
    expect(await count(keys.waits(runId), 'set')).toBe(
      3000 - RUN_FINISH_RELEASE_LIMIT
    );
    expect(await count(keys.runHooks(runId))).toBe(350);
    expect(await redis.zrange(keys.runCleanups(), 0, -1)).toEqual([runId]);

    // Released at once, whatever is still stored.
    const stillStored = (await redis.srandmember(keys.waits(runId)))!;
    expect(await redis.exists(keys.wait(runId, stillStored))).toBe(1);
    await expectRefusal(
      w,
      redis,
      () =>
        create(
          runId,
          event('wait_completed', {
            correlationId: stillStored,
            specVersion: SPEC8,
          })
        ),
      'WorkflowWorldError',
      { message: `Wait "${stillStored}" not found` }
    );
    const stale = plain[0]!;
    await expect(w.hooks.get(stale.hookId)).rejects.toSatisfy(
      HookNotFoundError.is
    );
    await expectRefusal(
      w,
      redis,
      () =>
        create(
          runId,
          event('hook_received', {
            correlationId: stale.hookId,
            specVersion: SPEC8,
            eventData: { payload: 1 },
          })
        ),
      'HookNotFoundError'
    );
    await expectRefusal(
      w,
      redis,
      () =>
        create(
          runId,
          event('hook_disposed', {
            correlationId: stale.hookId,
            specVersion: SPEC8,
          })
        ),
      'EntityConflictError'
    );
    expect(
      (await w.hooks.list({ runId, pagination: { limit: 100 } })).data
    ).toHaveLength(50);
    // Another run claims a released token before maintenance deleted it.
    const claimant = await createRun(w);
    const taken = await hook(create, claimant, `hook_${ulid()}`);
    const reclaimed = await create(
      claimant,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        specVersion: SPEC9,
        eventData: { token: plain[1]!.token },
      })
    );
    expect(reclaimed.event?.eventType).toBe('hook_created');
    // The retained hooks still hold their tokens.
    const conflict = await create(
      claimant,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        specVersion: SPEC9,
        eventData: { token: retained[0]!.token },
      })
    );
    expect(conflict.event?.eventType).toBe('hook_conflict');

    // The explicit entry (workers disabled) finishes the release.
    const pages = await drain(() => w.runMaintenance());
    expect(pages.some((p) => p.task === 'cleanup')).toBe(true);
    expect(await redis.exists(keys.waits(runId))).toBe(0);
    for (const waitId of waitIds.slice(0, 50)) {
      expect(await redis.exists(keys.wait(runId, waitId))).toBe(0);
    }
    expect(await count(keys.runCleanups())).toBe(0);
    expect(await redis.exists(keys.runCleanup(runId))).toBe(0);
    expect((await redis.zrange(keys.runHooks(runId), 0, -1)).sort()).toEqual(
      retained.map((h) => h.hookId).sort()
    );
    expect(
      await redis.zscore(
        keys.hookExpiry(),
        JSON.stringify([runId, retained[0]!.hookId])
      )
    ).toBe(String(retainedUntil.getTime()));
    expect(await redis.exists(keys.hookToken(plain[2]!.token))).toBe(0);
    // The claimant's hooks were never touched.
    expect((await w.hooks.getByToken(plain[1]!.token)).runId).toBe(claimant);
    expect((await w.hooks.getByToken(taken.token)).runId).toBe(claimant);
  }, 120_000);
});

describe('retention while a run is active', () => {
  it('keeps a live owner past its retention, and releases the hook at its finish', async () => {
    const keyPrefix = uniquePrefix('maintactive');
    const keys = createKeys(keyPrefix);
    const w = world(keyPrefix, { skipWorkers: true });
    const create = createOf(w);
    const owner = await createRun(w);
    const { hookId, token } = await hook(create, owner, `hook_${ulid()}`, {
      tokenRetentionUntil: new Date(Date.now() + 1000),
    });
    // A stale entry naming the active run (as a backfill race could leave).
    await redis.zadd(
      keys.hookExpiry(),
      Date.now() - 1,
      JSON.stringify([owner, hookId])
    );
    const claimant = await createRun(w);
    offset = HOUR_MS;
    await drain(() => w.runMaintenance());
    // The entry is dropped, not rescanned; the hook and token stay.
    expect(await count(keys.hookExpiry())).toBe(0);
    expect((await w.hooks.getByToken(token)).hookId).toBe(hookId);
    const result = await create(
      claimant,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        specVersion: SPEC9,
        eventData: { token },
      })
    );
    expect(result.event).toMatchObject({
      eventType: 'hook_conflict',
      eventData: { conflictingRunId: owner },
    });
    // Its finish reconsiders it: the retention is over, so it goes.
    await finish(create, owner);
    expect(await redis.exists(keys.hook(owner, hookId))).toBe(0);
    expect(await redis.exists(keys.hookToken(token))).toBe(0);
    expect(await count(keys.hookExpiry())).toBe(0);
  });
});

describe('legacy backfill, closing and restart', () => {
  it('indexes or deletes hooks no index covers, resumes after a close, and rests between passes', async () => {
    const keyPrefix = uniquePrefix('maintlegacy');
    const keys = createKeys(keyPrefix);
    const setup = world(keyPrefix, { skipWorkers: true });
    const create = createOf(setup);
    const expiring = await seedRetained(setup, 25, 100, HOUR_MS);
    const kept = await seedRetained(setup, 2, 10, 10 * HOUR_MS);
    const active = await createRun(setup);
    const activeHook = await hook(create, active, `hook_${ulid()}`);
    // A listed id no lookup can read.
    await redis.zadd(keys.hooks(), 0, 'hook_~stray');
    // What an earlier version left: no expiry index.
    await redis.del(keys.hookExpiry());
    offset = 2 * HOUR_MS;

    // A consumer takes one turn, then closes between pages.
    const first = world(keyPrefix);
    const turn = await first.runMaintenance();
    expect(turn.status).toBe('more');
    expect(turn.pages.length).toBeGreaterThan(0);
    const cursor = await redis.hget(keys.hookBackfill(), 'cursor');
    expect(cursor).toBeTruthy();
    await first.close();
    expect(await first.runMaintenance()).toEqual({
      status: 'stopped',
      pages: [],
    });
    const stopped = await count(keys.hooks());
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(await count(keys.hooks())).toBe(stopped);

    // Another process resumes from the stored cursor.
    const next = reaper(keyPrefix);
    const resumed = await next.page('backfill');
    expect(resumed.examined).toBeGreaterThan(0);
    expect((await redis.hget(keys.hookBackfill(), 'cursor'))! > cursor!).toBe(
      true
    );

    // A restarted consumer finishes on its own.
    const restarted = world(keyPrefix);
    await restarted.start();
    await until(
      () => redis.hget(keys.hookBackfill(), 'next'),
      (value) => value !== null,
      60_000
    );
    expect(await redis.hexists(keys.hookBackfill(), 'cursor')).toBe(0);
    const remaining = await redis.zrange(keys.hooks(), 0, -1);
    expect(remaining).toHaveLength(21);
    expect(remaining).toContain(activeHook.hookId);
    expect(remaining).not.toContain('hook_~stray');
    for (const token of expiring.tokens.slice(0, 20)) {
      expect(await redis.exists(keys.hookToken(token))).toBe(0);
    }
    // Still retained: indexed by its retention end, still conflicting.
    expect(await count(keys.hookExpiry())).toBe(20);
    expect((await restarted.hooks.getByToken(kept.tokens[0]!)).runId).toBe(
      kept.runIds[0]
    );

    // The pass rests: another page examines nothing.
    expect((await next.page('backfill')).examined).toBe(0);
  }, 120_000);
});

describe('two reapers beside a delivery', () => {
  it('reclaim everything in bounded pages while a held delivery keeps its lease', async () => {
    const keyPrefix = uniquePrefix('maintlease');
    const keys = createKeys(keyPrefix);
    const setup = world(keyPrefix, { skipWorkers: true });
    const create = createOf(setup);
    const big = await createRun(setup, { specVersion: SPEC8 });
    await Promise.all(
      Array.from({ length: 1500 }, () =>
        create(
          big,
          event('wait_created', {
            correlationId: `wait_${ulid()}`,
            specVersion: SPEC8,
            eventData: { resumeAt: new Date() },
          })
        )
      )
    );
    await Promise.all(
      Array.from({ length: 1500 }, () =>
        hook(create, big, `hook_${ulid()}`, {}, SPEC8)
      )
    );
    await finish(create, big, SPEC8);
    await seedRetained(setup, 20, 100, HOUR_MS);

    // A consumer with a short lease holds one delivery through several
    // heartbeats (renewed every third of 600 ms).
    const consumer = world(keyPrefix, { visibilityTimeoutMs: 600 });
    const gate = held();
    const recorded = recordDeliveries(consumer, async () => {
      await gate.released;
    });
    await consumer.queue(QUEUE, { runId: newRunId() });
    await until(
      () => recorded.deliveries.length,
      (n) => n === 1
    );

    // The reapers' clock is past every retention.
    const a = reaper(keyPrefix, 2 * HOUR_MS);
    const b = reaper(keyPrefix, 2 * HOUR_MS);
    const pages: MaintenancePage[] = [];
    // Reaper A stops after one page, between pages.
    const firstPage = await a.page('cleanup');
    expect(firstPage.examined).toBeLessThanOrEqual(MAINTENANCE_PAGE_LIMIT);
    await a.close();
    expect(await a.turn()).toEqual({ status: 'stopped', pages: [] });
    const c = reaper(keyPrefix, 2 * HOUR_MS);
    await Promise.all([
      drain(() => b.turn(), pages),
      drain(() => c.turn(), pages),
    ]);
    // Held past several renewals before it answers.
    await new Promise((resolve) => setTimeout(resolve, 1500));
    gate.release();
    await until(
      () => redis.zcard(keys.queueInflight()),
      (n) => n === 0
    );
    // One delivery: its lease never lapsed.
    expect(recorded.deliveries).toHaveLength(1);
    expect(recorded.deliveries[0]!.deliveryCount ?? 1).toBe(1);
    expect(
      await redis.exists(keys.queueMessage(recorded.deliveries[0]!.messageId))
    ).toBe(0);

    expect(pages.length).toBeGreaterThan(0);
    for (const page of pages) {
      expect(page.examined).toBeLessThanOrEqual(MAINTENANCE_PAGE_LIMIT);
    }
    expect(await redis.exists(keys.waits(big))).toBe(0);
    expect(await count(keys.runHooks(big))).toBe(0);
    expect(await count(keys.runCleanups())).toBe(0);
    expect(await count(keys.hookExpiry())).toBe(0);
    expect(await count(keys.hooks())).toBe(0);
    expect(await countKeys(`${keyPrefix}:hook-token:*`)).toBe(0);
  }, 180_000);
});
