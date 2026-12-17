/**
 * The deletion settings (`retention`: `deleteDataAfterMs`,
 * `deleteRunAfterMs`), driven by maintenance (`lua/run-retention.ts`).
 * Writers skip their workers; each maintainer is one process with its own
 * connection and a World clock the test sets. Nothing here sleeps for a
 * setting to pass.
 */
import {
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  startHookId,
} from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, afterEach, describe, expect, inject, it, vi } from 'vitest';
import {
  MAX_RETENTION_MS,
  MIN_RETENTION_MS,
  type RetentionConfig,
  resolveConfig,
} from '../src/config.js';
import type { WorldContext } from '../src/context.js';
import type { Diagnostics } from '../src/diagnostics.js';
import type { RedisWorld } from '../src/index.js';
import { createKeys, type Keys } from '../src/keys.js';
import { QUEUE_CLAIM } from '../src/lua/queue.js';
import { PURGE_PAGE_LIMIT } from '../src/lua/retention.js';
import {
  DELETED_RUN_FENCE_MS,
  RETENTION_RECHECK_MS,
} from '../src/lua/run-retention.js';
import {
  createMaintenance,
  type Maintenance,
  type MaintenancePage,
} from '../src/maintenance.js';
import { createConnections, evalScript, unwrapReply } from '../src/redis.js';
import { runRetentionPage } from '../src/storage/retention.js';
import { userStreamName } from '../src/streamer.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import { createOf, event, stateOf } from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const QUEUE = '__wkf_workflow_retention' as never;
const QUEUE_PREFIX = '__wkf_workflow_';
const encoder = new TextEncoder();

/**
 * Writers' World clock (`Date.now()`) runs `offset` from real time, so a
 * run can be finished "in the past". Redis time does not move.
 */
let offset = 0;
const realNow = Date.now.bind(Date);
vi.spyOn(Date, 'now').mockImplementation(() => realNow() + offset);
const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
const stdout = vi.spyOn(console, 'info').mockImplementation(() => {});
/** The lines that announce a deletion setting (stderr). */
const announced = () =>
  warn.mock.calls
    .map((call) => String(call[0]))
    .filter((line) => line.includes('maintenance deletes'));

const redis = createTestRedis();
const worlds: RedisWorld[] = [];
const maintainers: { close(): Promise<void> }[] = [];

afterEach(async () => {
  offset = 0;
  warn.mockClear();
  await Promise.all(maintainers.splice(0).map((m) => m.close()));
  await Promise.all(worlds.splice(0).map((w) => w.close()));
});
afterAll(async () => {
  vi.restoreAllMocks();
  await redis.quit();
});

interface Fixture {
  prefix: string;
  keys: Keys;
  world: RedisWorld;
}

function fixture(prefix = uniquePrefix('retain')): Fixture {
  const world = createTestWorld({ keyPrefix: prefix, skipWorkers: true });
  worlds.push(world);
  return { prefix, keys: createKeys(prefix), world };
}

type Maintainer = Maintenance & {
  ctx: WorldContext;
  /** The maintainer's World clock: fixed when set, else real time. */
  at?: number;
};

/** One maintaining process with its settings, its connection and its clock. */
function maintainer(
  prefix: string,
  retention: RetentionConfig = {},
  diagnostics?: Diagnostics
): Maintainer {
  const config = resolveConfig({
    url: inject('redisUrl'),
    keyPrefix: prefix,
    retention,
  });
  const connections = createConnections(config);
  const handle = {} as Maintainer;
  const ctx: WorldContext = {
    config,
    redis: connections.redis,
    keys: createKeys(prefix),
    signals: connections.signals,
    now: () => handle.at ?? realNow(),
    ...(diagnostics && { diagnostics }),
  };
  const maintenance = createMaintenance(ctx);
  Object.assign(handle, maintenance, {
    ctx,
    async close() {
      await maintenance.close();
      await connections.close();
    },
  });
  maintainers.push(handle);
  return handle;
}

/** Turns until idle. */
async function drain(m: Maintainer): Promise<MaintenancePage[]> {
  const pages: MaintenancePage[] = [];
  for (let i = 0; i < 1000; i++) {
    const turn = await m.turn();
    pages.push(...turn.pages);
    if (turn.status === 'idle') return pages;
    if (turn.status === 'stopped') throw new Error('stopped');
  }
  throw new Error('maintenance never went idle');
}

const marker = (label: string) => encoder.encode(`RETAIN-${label}-${ulid()}`);
const started = {
  inBand: true,
  expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
};

interface RunShape {
  /** Writer clock offset (ms) while the run is written. */
  at?: number;
  steps?: number;
  hook?: { retainMs?: number };
  wait?: boolean;
  stream?: boolean;
  /** A message of the run: delayed 10 minutes, or due now. */
  message?: 'delayed' | 'due';
  finish?: boolean;
  runId?: string;
}

/** A run with the parts asked for, finished unless `finish: false`. */
async function seed(t: Fixture, shape: RunShape = {}) {
  offset = shape.at ?? 0;
  const create = createOf(t.world);
  const runId = shape.runId ?? newRunId();
  const input = marker('input');
  const output = marker('output');
  try {
    await create(
      runId,
      event('run_created', {
        specVersion: SPEC9,
        eventData: { deploymentId: 'dpl_test', workflowName: 'wf', input },
      })
    );
    await create(runId, event('run_started', { specVersion: SPEC9 }), started);
    for (let i = 0; i < (shape.steps ?? 0); i++) {
      await create(
        runId,
        event('step_created', {
          correlationId: `step_${ulid()}`,
          specVersion: SPEC9,
          eventData: { stepName: 's', input },
        })
      );
    }
    let hook: { hookId: string; token: string } | undefined;
    if (shape.hook) {
      hook = { hookId: `hook_${ulid()}`, token: `tok-${ulid()}` };
      await create(
        runId,
        event('hook_created', {
          correlationId: hook.hookId,
          specVersion: SPEC9,
          eventData: {
            token: hook.token,
            ...(shape.hook.retainMs && {
              tokenRetentionUntil: new Date(Date.now() + shape.hook.retainMs),
            }),
          },
        })
      );
    }
    if (shape.wait) {
      await create(
        runId,
        event('wait_created', {
          correlationId: `wait_${ulid()}`,
          specVersion: SPEC9,
          eventData: { resumeAt: new Date(Date.now() + HOUR) },
        })
      );
    }
    // Stream and queue writes check the World clock against Redis time.
    offset = 0;
    if (shape.stream) {
      await t.world.streams.write(runId, userStreamName(runId), input);
    }
    let messageId: string | undefined;
    if (shape.message) {
      const sent = await t.world.queue(
        QUEUE,
        {
          runId,
          runInput: {
            input,
            deploymentId: 'dpl_test',
            workflowName: 'wf',
            specVersion: SPEC9,
          },
        } as never,
        shape.message === 'delayed' ? { delaySeconds: 600 } : {}
      );
      messageId = String(sent.messageId);
    }
    offset = shape.at ?? 0;
    if (shape.finish !== false) {
      await create(
        runId,
        event('run_completed', { specVersion: SPEC9, eventData: { output } })
      );
    }
    return { runId, input, output, hook, messageId };
  } finally {
    offset = 0;
  }
}

async function completedAt(t: Fixture, runId: string): Promise<number> {
  return Number(await redis.hget(t.keys.run(runId), 'completedAt'));
}

/** Whether any key under the prefix still holds these bytes. */
async function holds(prefix: string, bytes: Uint8Array) {
  const needle = Buffer.from(bytes);
  for (const key of await keysOf(prefix)) {
    const type = await redis.type(key);
    let values: Buffer[] = [];
    if (type === 'string')
      values = [(await redis.getBuffer(key)) ?? Buffer.alloc(0)];
    else if (type === 'hash') values = await redis.hvalsBuffer(key);
    else if (type === 'list') values = await redis.lrangeBuffer(key, 0, -1);
    if (values.some((v) => v.includes(needle))) return true;
  }
  return false;
}

async function keysOf(prefix: string): Promise<string[]> {
  const keys: string[] = [];
  let cursor = '0';
  do {
    const [next, page] = await redis.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      1000
    );
    cursor = next;
    keys.push(...page);
  } while (cursor !== '0');
  return keys.sort();
}

/** Keys and values that name a run id. */
async function stateNaming(prefix: string, id: string, shared = true) {
  const all = await stateOf(redis, prefix);
  const state = new Map([...all].filter(([key]) => key.includes(id)));
  if (!shared) return state;
  // And its entries in shared keys: index scores, set members, fields.
  // Only keys outside any run: a lookup can take an incremental rehash
  // step, which changes how DUMP orders a large hash's entries.
  for (const key of all.keys()) {
    if (key.includes(id) || key.includes('{')) continue;
    const type = await redis.type(key);
    let entry: string | null = null;
    if (type === 'zset') entry = await redis.zscore(key, id);
    else if (type === 'set')
      entry = (await redis.sismember(key, id)) ? 'member' : null;
    else if (type === 'hash') entry = await redis.hget(key, id);
    if (entry !== null) state.set(`${key}#${id}`, entry);
  }
  return state;
}

/**
 * A key's shape without timestamps or ids that differ between two
 * prefixes: its type and its field names, members or length.
 */
async function shapeOf(prefix: string) {
  const shape = new Map<string, string>();
  // Entity ids and tokens are fresh per run; run ids are the same.
  const ids = (text: string) =>
    text
      .replace(/(step|hook|wait)_[0-9A-Z]{26}/g, '$1_*')
      .replace(/tok-[0-9A-Z]{26}/g, 'tok-*');
  for (const key of await keysOf(prefix)) {
    // Write receipts: digests, expiring within seconds of each write.
    if (key.includes(':receipt:')) continue;
    const name = ids(key.slice(prefix.length));
    const type = await redis.type(key);
    let detail = '';
    if (type === 'hash') detail = (await redis.hkeys(key)).sort().join(',');
    else if (type === 'zset')
      detail = (await redis.zrange(key, 0, -1)).sort().join(',');
    else if (type === 'set')
      detail = (await redis.smembers(key)).sort().join(',');
    else if (type === 'list') detail = String(await redis.llen(key));
    shape.set(name, ids(`${type}:${detail}`));
  }
  return shape;
}

function diff(a: Map<string, string>, b: Map<string, string>) {
  const out: Record<string, [string | undefined, string | undefined]> = {};
  for (const key of new Set([...a.keys(), ...b.keys()])) {
    if (a.get(key) !== b.get(key)) out[key] = [a.get(key), b.get(key)];
  }
  return out;
}

const tasksOf = (pages: MaintenancePage[]) => [
  ...new Set(pages.map((p) => p.task)),
];
const removedBy = (pages: MaintenancePage[], task: string) =>
  pages.filter((p) => p.task === task).reduce((n, p) => n + p.removed, 0);

async function readable(t: Fixture, runId: string) {
  return t.world.runs.get(runId).then(
    (run) => run,
    (e: Error) => e
  );
}

describe('settings unset', () => {
  it('never deletes, expires or indexes anything, however late the clock', async () => {
    const t = fixture();
    const { runId } = await seed(t, {
      at: -2 * HOUR,
      steps: 2,
      hook: {},
      wait: true,
      stream: true,
    });
    const m = maintainer(t.prefix);
    await drain(m);
    const before = await stateOf(redis, t.prefix);
    // Two centuries later: maintenance runs its usual tasks only.
    m.at = realNow() + 200 * 365 * 24 * HOUR;
    const pages = await drain(m);
    expect(tasksOf(pages)).toEqual(['cleanup', 'expire', 'backfill', 'purge']);
    expect(await stateOf(redis, t.prefix)).toEqual(before);
    expect(await redis.exists(t.keys.retentionOn())).toBe(0);
    expect(await redis.exists(t.keys.runsFinished())).toBe(0);
    expect((await t.world.runs.get(runId)).status).toBe('completed');
    // No key got a lifetime (write receipts have theirs from the start).
    for (const key of before.keys()) {
      if (!key.includes(':receipt:'))
        expect(await redis.pttl(key), key).toBe(-1);
    }
    expect(announced()).toEqual([]);
  });

  it('a finish indexes nothing until some process turns a setting on', async () => {
    const t = fixture();
    await seed(t);
    expect(await redis.exists(t.keys.runsFinished())).toBe(0);
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    expect(await redis.get(t.keys.retentionOn())).toBe('1');
    // From now on every finish indexes its run, by its completedAt.
    const { runId } = await seed(t);
    expect(await redis.zscore(t.keys.runsFinished(), runId)).toBe(
      String(await completedAt(t, runId))
    );
  });
});

describe('what is never touched', () => {
  it('a run not finished, or whose finish is absent or malformed, keeps every key', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const running = await seed(t, { finish: false, stream: true });
    const noFinish = await seed(t, { stream: true });
    const malformed = await seed(t, { stream: true });
    const huge = await seed(t, { stream: true });
    await redis.hdel(t.keys.run(noFinish.runId), 'completedAt');
    await redis.hset(t.keys.run(malformed.runId), 'completedAt', '12e3');
    await redis.hset(t.keys.run(huge.runId), 'completedAt', '1'.repeat(16));
    // A run being finished: still running, already in the index (as a
    // finish that indexed before its status changed would leave it).
    const finishing = await seed(t, { finish: false });
    await redis.hset(t.keys.run(finishing.runId), 'completedAt', '1');
    const ids = [running, noFinish, malformed, huge, finishing].map(
      (r) => r.runId
    );
    for (const id of ids) await redis.zadd(t.keys.runsFinished(), 1, id);
    await redis.zadd(t.keys.runsKept(), 1, running.runId);
    // Their own keys; their index entries are looked at below.
    const before = await Promise.all(
      ids.map((id) => stateNaming(t.prefix, id, false))
    );
    m.at = realNow() + 1000 * 24 * HOUR;
    const pages = await drain(m);
    expect(removedBy(pages, 'deleteRuns')).toBe(0);
    const after = await Promise.all(
      ids.map((id) => stateNaming(t.prefix, id, false))
    );
    expect(after).toEqual(before);
    // Dropped from the indexes, not deleted; a later finish indexes again.
    expect(await redis.zrange(t.keys.runsFinished(), 0, -1)).toEqual([]);
    expect(await redis.zrange(t.keys.runsKept(), 0, -1)).toEqual([]);
  });
});

describe('boundaries', () => {
  it('a run is due exactly at completedAt + setting, not a millisecond before', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, {
      deleteDataAfterMs: MINUTE,
      deleteRunAfterMs: HOUR,
    });
    await m.turn();
    const { runId, input } = await seed(t);
    const done = await completedAt(t, runId);
    m.at = done + MINUTE - 1;
    expect(removedBy(await drain(m), 'deleteData')).toBe(0);
    expect(await holds(t.prefix, input)).toBe(true);
    m.at = done + MINUTE;
    expect(removedBy(await drain(m), 'deleteData')).toBe(1);
    expect(await holds(t.prefix, input)).toBe(false);
    m.at = done + HOUR - 1;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(0);
    expect((await t.world.runs.get(runId)).status).toBe('completed');
    m.at = done + HOUR;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    expect(await readable(t, runId)).toMatchObject({
      name: 'WorkflowRunNotFoundError',
    });
  });

  it('a stale index score never makes a run due early: its stored finish decides', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId } = await seed(t);
    await redis.zadd(t.keys.runsFinished(), 1, runId);
    m.at = realNow() + HOUR - MINUTE;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(0);
    expect(await redis.zscore(t.keys.runsFinished(), runId)).toBe(
      String(await completedAt(t, runId))
    );
  });
});

describe('deleteDataAfterMs alone', () => {
  it('deletes payloads as deleteDataMany does, keeps every record, and never rescans kept runs', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteDataAfterMs: HOUR });
    await m.turn();
    const runs = await Promise.all(
      Array.from({ length: 5 }, () =>
        seed(t, { steps: 1, hook: {}, stream: true })
      )
    );
    m.at = realNow() + 2 * HOUR;
    const pages = await drain(m);
    expect(removedBy(pages, 'deleteData')).toBe(5);
    expect(tasksOf(pages)).not.toContain('deleteRuns');
    for (const { runId, input, output } of runs) {
      const run = await t.world.runs.get(runId);
      expect(run.status).toBe('completed');
      expect(run.input).toBeUndefined();
      expect(run.output).toBeUndefined();
      expect(await holds(t.prefix, input)).toBe(false);
      expect(await holds(t.prefix, output)).toBe(false);
      expect(
        (await t.world.events.list({ runId })).data.map((e) => e.eventType)
      ).toContain('run_completed');
      expect(await redis.hget(t.keys.runPurge(runId), 'origin')).toBe('policy');
      // The same answer a request gets for a run already expired.
      expect(
        (await t.world.runs.deleteDataMany!({ runIds: [runId] })).results
      ).toEqual([{ runId, outcome: 'already_deleted' }]);
    }
    expect(await redis.zcard(t.keys.runsKept())).toBe(5);
    expect(await redis.exists(t.keys.runsFinished())).toBe(0);
    // A year later, the kept runs are not looked at again.
    m.at = realNow() + 365 * 24 * HOUR;
    const later = await m.turn();
    const data = later.pages.filter((p) => p.task === 'deleteData');
    expect(data).toEqual([
      { task: 'deleteData', examined: 0, removed: 0, unresolved: 0 },
    ]);
    expect((await t.world.runs.get(runs[0]!.runId)).status).toBe('completed');
  });
});

describe('deleteRunAfterMs', () => {
  it('leaves exactly the fence beside what a prefix that never had the run holds', async () => {
    const withRun = fixture();
    const never = fixture();
    const neighbours = [newRunId(), newRunId()];
    const settings = { deleteRunAfterMs: HOUR };
    const a = maintainer(withRun.prefix, settings);
    const b = maintainer(never.prefix, settings);
    await a.turn();
    await b.turn();
    const target = await seed(withRun, {
      at: -2 * HOUR,
      steps: 3,
      hook: {},
      wait: true,
      stream: true,
      message: 'delayed',
    });
    // Every id a neighbour's keys can be found by: its run id, its hook
    // ids and tokens (global owners).
    const needles: string[] = [...neighbours];
    for (const t of [withRun, never]) {
      // One neighbour still running, one finished but not due.
      const first = await seed(t, {
        runId: neighbours[0],
        finish: false,
        steps: 1,
        hook: {},
        stream: true,
      });
      const second = await seed(t, {
        runId: neighbours[1],
        steps: 1,
        hook: {},
        wait: true,
        stream: true,
      });
      // The finished one's hook went with its finish.
      if (t === withRun) needles.push(first.hook!.hookId, first.hook!.token);
      expect(second.hook).toBeDefined();
    }
    const neighbourBefore = await Promise.all(
      needles.map((id) => stateNaming(withRun.prefix, id))
    );
    expect(neighbourBefore.every((state) => state.size > 0)).toBe(true);
    a.at = realNow();
    b.at = realNow();
    expect(removedBy(await drain(a), 'deleteRuns')).toBe(1);
    await drain(b);
    const extra = diff(
      await shapeOf(withRun.prefix),
      await shapeOf(never.prefix)
    );
    // Explained, key by key:
    // - the fence: the purge record, cut to expiredAt and deletedAt;
    // - purge-backfill: the purge's one-time inventory of the prefix,
    //   marked done by the first purge (here, the deleted run's).
    expect(extra).toEqual({
      [`:{${target.runId}}:purge`]: ['hash:deletedAt,expiredAt', undefined],
      ':purge-backfill': ['string:', undefined],
    });
    // Neighbours: byte for byte.
    expect(
      await Promise.all(needles.map((id) => stateNaming(withRun.prefix, id)))
    ).toEqual(neighbourBefore);
    expect(await holds(withRun.prefix, target.input)).toBe(false);
    expect(await holds(withRun.prefix, target.output)).toBe(false);
  });

  it('answers not found everywhere after the seal', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId, hook } = await seed(t, {
      at: -2 * HOUR,
      hook: {},
      stream: true,
    });
    await drain(m);
    expect(await readable(t, runId)).toMatchObject({
      name: 'WorkflowRunNotFoundError',
    });
    expect(
      (await t.world.runs.list({})).data.map((r) => r.runId)
    ).not.toContain(runId);
    expect(
      (await t.world.runs.list({ status: 'completed' })).data.map(
        (r) => r.runId
      )
    ).not.toContain(runId);
    expect(
      (await t.world.hooks.list({})).data.map((h) => h.hookId)
    ).not.toContain(hook!.hookId);
    await expect(t.world.hooks.get(hook!.hookId)).rejects.toThrow();
    await expect(t.world.hooks.getByToken(hook!.token)).rejects.toThrow();
    expect(
      (await t.world.runs.deleteDataMany!({ runIds: [runId] })).results
    ).toEqual([{ runId, outcome: 'not_found' }]);
  });

  it('refuses every late write, creating no key', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId } = await seed(t, { at: -2 * HOUR, stream: true });
    await drain(m);
    const create = createOf(t.world);
    // Every key but write receipts, which any write leaves: a digest of its
    // arguments and its reply, expiring within seconds.
    const durable = async () => {
      const state = await stateOf(redis, t.prefix);
      for (const key of state.keys()) {
        if (!key.includes(':receipt:')) continue;
        const ttl = await redis.pttl(key);
        expect(ttl, key).toBeGreaterThan(0);
        expect(ttl, key).toBeLessThanOrEqual(35_000);
        state.delete(key);
      }
      return state;
    };
    const before = await durable();
    const refusals: Record<string, unknown> = {};
    const attempt = async (label: string, write: () => Promise<unknown>) => {
      refusals[label] = await write().then(
        (value) => ({ resolved: value === undefined ? 'void' : 'value' }),
        (e: Error & { status?: number; code?: string }) => ({
          name: e.name,
          status: e.status,
          code: e.code,
        })
      );
      expect(await durable(), label).toEqual(before);
    };
    await attempt('run_created', () =>
      create(
        runId,
        event('run_created', {
          specVersion: SPEC9,
          eventData: {
            deploymentId: 'dpl_test',
            workflowName: 'wf',
            input: marker('late'),
          },
        })
      )
    );
    await attempt('run_started', () =>
      create(runId, event('run_started', { specVersion: SPEC9 }), started)
    );
    await attempt('step_created', () =>
      create(
        runId,
        event('step_created', {
          correlationId: `step_${ulid()}`,
          specVersion: SPEC9,
          eventData: { stepName: 's', input: marker('late') },
        })
      )
    );
    await attempt('hook_created', () =>
      create(
        runId,
        event('hook_created', {
          correlationId: `hook_${ulid()}`,
          specVersion: SPEC9,
          eventData: { token: `tok-${ulid()}` },
        })
      )
    );
    await attempt('run_failed', () =>
      create(
        runId,
        event('run_failed', {
          specVersion: SPEC9,
          eventData: { error: { message: 'late' } },
        })
      )
    );
    await attempt('run_cancelled', () =>
      create(runId, event('run_cancelled', { specVersion: SPEC9 }))
    );
    await attempt('stream write', () =>
      t.world.streams.write(runId, userStreamName(runId), marker('late'))
    );
    await attempt('queue', () =>
      t.world.queue(QUEUE, {
        runId,
        runInput: {
          input: marker('late'),
          deploymentId: 'dpl_test',
          workflowName: 'wf',
          specVersion: SPEC9,
        },
      } as never)
    );
    const cancelled = {
      name: 'WorkflowWorldError',
      status: 409,
      code: 'START_HOOK_CANDIDATE_CANCELLED',
    };
    const notFound = { name: 'WorkflowRunNotFoundError' };
    expect(refusals).toEqual({
      // The start-hook fence's answer: the SDK takes it as final.
      run_created: cancelled,
      run_started: cancelled,
      step_created: notFound,
      hook_created: notFound,
      run_failed: notFound,
      run_cancelled: notFound,
      // As for a run whose data expired: the bytes are dropped, the
      // message never stored.
      'stream write': { resolved: 'void' },
      queue: { resolved: 'value' },
    });
  });

  it('keeps the fence for a set time; after it, nothing of the prefix names the run', async () => {
    const t = fixture();
    const never = fixture();
    const settings = { deleteRunAfterMs: HOUR };
    const m = maintainer(t.prefix, settings);
    const n = maintainer(never.prefix, settings);
    await m.turn();
    await n.turn();
    const { runId, hook } = await seed(t, {
      at: -2 * HOUR,
      steps: 2,
      hook: {},
      wait: true,
      stream: true,
      message: 'delayed',
    });
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    await drain(n);
    const fence = t.keys.runPurge(runId);
    const ttl = await redis.pttl(fence);
    expect(ttl).toBeGreaterThan(DELETED_RUN_FENCE_MS - MINUTE);
    expect(ttl).toBeLessThanOrEqual(DELETED_RUN_FENCE_MS);
    // The fence is the only key the deletion gave a lifetime.
    for (const key of await keysOf(t.prefix)) {
      if (key !== fence && !key.includes(':receipt:'))
        expect(await redis.pttl(key), key).toBe(-1);
    }
    // At its end Redis removes it, and the prefix is the one that never
    // had the run (but for the purge's one-time inventory mark).
    await redis.pexpire(fence, 1);
    await vi.waitFor(async () => expect(await redis.exists(fence)).toBe(0));
    for (const id of [runId, hook!.hookId, hook!.token]) {
      expect(await stateNaming(t.prefix, id), id).toEqual(new Map());
    }
    expect(diff(await shapeOf(t.prefix), await shapeOf(never.prefix))).toEqual({
      ':purge-backfill': ['string:', undefined],
    });
    expect(await readable(t, runId)).toMatchObject({
      name: 'WorkflowRunNotFoundError',
    });
    m.at = realNow() + 1000 * 24 * HOUR;
    const later = await drain(m);
    expect(removedBy(later, 'deleteRuns')).toBe(0);
    expect((await keysOf(t.prefix)).filter((k) => k.includes(runId))).toEqual(
      []
    );
  });

  it('never removes a token or hook id that another run holds now', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const target = await seed(t, { at: -2 * HOUR });
    const holder = await seed(t, { finish: false, hook: {} });
    // The deleted run's start-hook decision and start hook id, both since
    // taken by another run (staged: owners move only through claims).
    await redis.hset(t.keys.startHook(target.runId), {
      decision: 'accepted',
      token: holder.hook!.token,
    });
    const startHook = startHookId(target.runId);
    await redis.set(t.keys.hookId(startHook), holder.runId);
    const owners = async () => [
      await redis.hgetall(t.keys.hookToken(holder.hook!.token)),
      await redis.get(t.keys.hookId(startHook)),
    ];
    const before = await owners();
    expect(before[0]).toMatchObject({ runId: holder.runId });
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    expect(await owners()).toEqual(before);
    expect(await redis.exists(t.keys.startHook(target.runId))).toBe(0);
  });

  it('waits for a live delivery of the run, then deletes its message', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId, input, messageId } = await seed(t, {
      at: -2 * HOUR,
      message: 'due',
    });
    // Due now and claimed with a long lease: in flight.
    const claimed = unwrapReply(
      QUEUE_CLAIM,
      await evalScript(
        redis,
        QUEUE_CLAIM,
        [],
        [t.prefix, 10, 600, 600_000, `lease-${ulid()}`, '0', QUEUE_PREFIX]
      )
    );
    expect(claimed.length).toBeGreaterThan(1);
    await drain(m);
    // Unreadable already, kept whole while the delivery runs.
    expect((await t.world.runs.get(runId)).input).toBeUndefined();
    expect(await redis.zscore(t.keys.runsDeferred(), runId)).not.toBeNull();
    // The lease lapses (Redis time), and the retry is due.
    await redis.zadd(t.keys.queueInflight(), 0, messageId!);
    m.at = realNow() + 60_000;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    expect(await redis.exists(t.keys.queueMessage(messageId!))).toBe(0);
    expect(await holds(t.prefix, input)).toBe(false);
  });

  it('deletes a parked message of the run', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId, messageId } = await seed(t, {
      at: -2 * HOUR,
      message: 'delayed',
    });
    await redis.hset(t.keys.queueMessage(messageId!), 'state', 'parked');
    await redis.zrem(t.keys.queueDue(), messageId!);
    await redis.zadd(t.keys.queueParked(), 0, messageId!);
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    expect(await redis.exists(t.keys.queueMessage(messageId!))).toBe(0);
    expect(await redis.zcard(t.keys.queueParked())).toBe(0);
    expect(await readable(t, runId)).toMatchObject({
      name: 'WorkflowRunNotFoundError',
    });
  });

  it('keeps a run whose hook token is retained until the retention ends, payloads first', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    await m.turn();
    const { runId, input, hook } = await seed(t, {
      at: -2 * HOUR,
      hook: { retainMs: 5 * HOUR },
    });
    const until = Number(
      await redis.hget(t.keys.hook(runId, hook!.hookId), 'tokenRetentionUntil')
    );
    m.at = until - 1;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(0);
    expect(await holds(t.prefix, input)).toBe(false);
    expect((await t.world.runs.get(runId)).status).toBe('completed');
    expect(await redis.hget(t.keys.hookToken(hook!.token), 'runId')).toBe(
      runId
    );
    expect(await redis.zscore(t.keys.runsDeferred(), runId)).toBe(
      String(until)
    );
    m.at = until;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(1);
    expect(await redis.exists(t.keys.hookToken(hook!.token))).toBe(0);
    expect(await redis.exists(t.keys.hookId(hook!.hookId))).toBe(0);
  });

  it('keeps a run with a stream it cannot prove its own, reports it, and looks again later', async () => {
    const t = fixture();
    const counted: [string, unknown, number | undefined][] = [];
    const diagnostics: Diagnostics = {
      count: (name, labels, value) => counted.push([name, labels, value]),
      time() {},
      gauge() {},
    };
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR }, diagnostics);
    await m.turn();
    const { runId, input } = await seed(t, { at: -2 * HOUR });
    const legacy = `strm_legacy_${ulid()}`;
    const bytes = marker('legacy');
    await redis.rpush(t.keys.streamChunks(legacy), Buffer.from(bytes));
    await redis.sadd(t.keys.runStreams(runId), legacy);
    m.at = realNow();
    const pages = await drain(m);
    expect(
      pages
        .filter((p) => p.task === 'deleteRuns')
        .reduce((n, p) => n + (p.unresolved ?? 0), 0)
    ).toBe(1);
    expect(counted).toContainEqual([
      'maintenance.unresolved',
      { task: 'deleteRuns' },
      1,
    ]);
    expect(await holds(t.prefix, bytes)).toBe(true);
    expect(await holds(t.prefix, input)).toBe(true);
    expect((await t.world.runs.get(runId)).status).toBe('completed');
    // Not again before the recheck.
    m.at = realNow() + RETENTION_RECHECK_MS - MINUTE;
    expect(removedBy(await drain(m), 'deleteRuns')).toBe(0);
    // The operator removes the name; the next look deletes the run.
    await redis.del(t.keys.streamChunks(legacy));
    m.at = realNow() + RETENTION_RECHECK_MS + MINUTE;
    const later = await drain(m);
    expect(removedBy(later, 'deleteRuns')).toBe(1);
    expect(counted).toContainEqual([
      'maintenance.removed',
      { task: 'deleteRuns' },
      1,
    ]);
    expect(
      counted.some(
        ([name, labels]) =>
          name === 'maintenance.pages' &&
          (labels as { task: string }).task === 'deleteRuns'
      )
    ).toBe(true);
  });

  it('an interrupted deletion resumes from another process and ends in the same state', async () => {
    const t = fixture();
    const reference = fixture();
    const shape = {
      at: -2 * HOUR,
      steps: 12,
      hook: {},
      wait: true,
      stream: true,
      message: 'delayed',
    } as const;
    const a = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    const b = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    const r = maintainer(reference.prefix, { deleteRunAfterMs: HOUR });
    await a.turn();
    await r.turn();
    const { runId } = await seed(t, shape);
    await seed(reference, { ...shape, runId });
    // Upgraded prefixes: the purge's one-time inventory, a SCAN of the
    // whole database other suites fill, is not what this test pages.
    await redis.set(t.keys.purgeBackfill(), 'done');
    await redis.set(reference.keys.purgeBackfill(), 'done');
    // Pages of 3 items, alternating processes.
    let sealedSeen = false;
    let calls = 0;
    for (let i = 0; ; i++) {
      const ctx = (i % 2 === 0 ? a : b).ctx;
      const page = await runRetentionPage(ctx, {
        task: 'runs',
        afterMs: HOUR,
        restMs: HOUR,
        budget: 3,
        gatePrefixes: [QUEUE_PREFIX],
      });
      calls++;
      expect(page.examined).toBeLessThanOrEqual(3);
      if (await redis.hexists(t.keys.runPurge(runId), 'dphase')) {
        sealedSeen = true;
        // A deletion in progress never expires: only its finished fence.
        expect(await redis.pttl(t.keys.runPurge(runId))).toBe(-1);
        expect(await readable(t, runId)).toMatchObject({
          name: 'WorkflowRunNotFoundError',
        });
      }
      if (!page.more) break;
      if (i > 500) throw new Error('never finished');
    }
    expect(sealedSeen).toBe(true);
    expect(calls).toBeGreaterThan(5);
    await drain(r);
    const extra = diff(
      await shapeOf(t.prefix),
      await shapeOf(reference.prefix)
    );
    // The same run deleted in one go leaves the same keys.
    expect(extra).toEqual({});
    expect(await keysOf(t.prefix)).toEqual(
      expect.arrayContaining([t.keys.runPurge(runId)])
    );
    expect((await keysOf(t.prefix)).filter((k) => k.includes(runId))).toEqual([
      t.keys.runPurge(runId),
    ]);
  });
});

describe('more than one page', () => {
  it('the purge follows every page of expired payloads in the same turn', async () => {
    const t = fixture();
    await redis.set(t.keys.purgeBackfill(), 'done');
    const m = maintainer(t.prefix, { deleteDataAfterMs: HOUR });
    await m.turn();
    // Two items each (the run and its stream): more than one page.
    const runs: Awaited<ReturnType<typeof seed>>[] = [];
    for (let i = 0; i < 6; i++) {
      runs.push(
        ...(await Promise.all(
          Array.from({ length: 20 }, () => seed(t, { stream: true }))
        ))
      );
    }
    m.at = realNow() + 2 * HOUR;
    const turn = await m.turn();
    expect(turn.status).toBe('idle');
    expect(
      turn.pages.filter((p) => p.task === 'deleteData').length
    ).toBeGreaterThan(1);
    expect(removedBy(turn.pages, 'deleteData')).toBe(runs.length);
    expect(await redis.zcard(t.keys.runPurges())).toBe(0);
    for (const { input } of runs.slice(-3)) {
      expect(await holds(t.prefix, input)).toBe(false);
    }
  });
});

describe('finding due runs', () => {
  it('backfills runs finished before any setting, whichever process finished them', async () => {
    const t = fixture();
    const old = await Promise.all(
      Array.from({ length: 3 }, () => seed(t, { at: -3 * HOUR }))
    );
    expect(await redis.exists(t.keys.runsFinished())).toBe(0);
    const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
    const pages = await drain(m);
    expect(tasksOf(pages)).toEqual([
      'cleanup',
      'expire',
      'backfill',
      'finishedBackfill',
      'deleteRuns',
      'purge',
    ]);
    expect(removedBy(pages, 'deleteRuns')).toBe(3);
    for (const { runId } of old) {
      expect(await readable(t, runId)).toMatchObject({
        name: 'WorkflowRunNotFoundError',
      });
    }
    // A complete pass rests: the next turn examines nothing.
    const next = await m.turn();
    expect(next.pages.find((p) => p.task === 'finishedBackfill')).toEqual({
      task: 'finishedBackfill',
      examined: 0,
      removed: 0,
    });
  });

  it('runs finished by a process without settings are found by one with them', async () => {
    const t = fixture();
    const m = maintainer(t.prefix, { deleteDataAfterMs: HOUR });
    await m.turn();
    // `t.world` has no setting of its own.
    const { runId, input } = await seed(t, { at: -2 * HOUR });
    expect(await redis.zscore(t.keys.runsFinished(), runId)).not.toBeNull();
    expect(removedBy(await drain(m), 'deleteData')).toBe(1);
    expect(await holds(t.prefix, input)).toBe(false);
  });
});

describe('a fleet', () => {
  it('the shortest setting of any maintaining process wins, and each says so once', async () => {
    const t = fixture();
    const long = maintainer(t.prefix, { deleteRunAfterMs: 30 * 24 * HOUR });
    const short = maintainer(t.prefix, { deleteRunAfterMs: 2 * HOUR });
    await long.turn();
    await long.turn();
    const { runId } = await seed(t, { at: -3 * HOUR });
    expect(removedBy(await drain(long), 'deleteRuns')).toBe(0);
    expect((await t.world.runs.get(runId)).status).toBe('completed');
    expect(removedBy(await drain(short), 'deleteRuns')).toBe(1);
    // Never on stdout: a CLI that loads the World prints its answer there.
    expect(stdout).not.toHaveBeenCalled();
    expect(announced()).toEqual([
      '[better-world-redis] maintenance deletes finished runs whole 30d after they finished (deleteRunAfterMs); any maintaining process with a shorter setting deletes sooner',
      '[better-world-redis] maintenance deletes finished runs whole 2h after they finished (deleteRunAfterMs); any maintaining process with a shorter setting deletes sooner',
    ]);
  });
});

describe('configuration', () => {
  const resolve = (
    retention?: unknown,
    env: Record<string, string | undefined> = {}
  ) =>
    resolveConfig(
      { url: 'redis://localhost', retention } as never,
      env as never
    ).retention;

  it('is off by default', () => {
    expect(resolve()).toEqual({});
    expect(
      resolve(undefined, { WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: ' ' })
    ).toEqual({});
  });

  it('reads the environment, and an option wins over it', () => {
    expect(
      resolve(undefined, {
        WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS: '60000',
        WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: '3600000',
      })
    ).toEqual({ deleteDataAfterMs: MINUTE, deleteRunAfterMs: HOUR });
    expect(
      resolve(
        { deleteRunAfterMs: 2 * HOUR },
        { WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: 'nonsense' }
      )
    ).toEqual({ deleteRunAfterMs: 2 * HOUR });
  });

  it.each([
    [{ deleteRunAfterMs: MIN_RETENTION_MS - 1 }, {}],
    [{ deleteDataAfterMs: 0 }, {}],
    [{ deleteDataAfterMs: -MINUTE }, {}],
    [{ deleteDataAfterMs: 1.5 * MINUTE + 0.5 }, {}],
    [{ deleteDataAfterMs: Number.NaN }, {}],
    [{ deleteDataAfterMs: Number.POSITIVE_INFINITY }, {}],
    [{ deleteDataAfterMs: MAX_RETENTION_MS + 1 }, {}],
    [{ deleteDataAfterMs: '3600000' }, {}],
    [{ deleteDataAfterMs: 2 * HOUR, deleteRunAfterMs: HOUR }, {}],
    ['7d', {}],
    [null, {}],
    [undefined, { WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: '1h' }],
    [undefined, { WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: '59999' }],
    [undefined, { WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS: '-60000' }],
    [undefined, { WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS: '6e4' }],
    [
      undefined,
      {
        WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS: '7200000',
        WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: '3600000',
      },
    ],
  ])('refuses %j with environment %j', (retention, env) => {
    expect(() => resolve(retention, env)).toThrow(
      /retention|RETENTION|DELETE/i
    );
  });

  it('accepts the bounds', () => {
    expect(
      resolve({
        deleteDataAfterMs: MIN_RETENTION_MS,
        deleteRunAfterMs: MAX_RETENTION_MS,
      })
    ).toEqual({
      deleteDataAfterMs: MIN_RETENTION_MS,
      deleteRunAfterMs: MAX_RETENTION_MS,
    });
    expect(
      resolve({ deleteDataAfterMs: HOUR, deleteRunAfterMs: HOUR })
    ).toEqual({
      deleteDataAfterMs: HOUR,
      deleteRunAfterMs: HOUR,
    });
  });

  it('createWorld throws on an invalid setting', () => {
    expect(() =>
      createTestWorld({
        skipWorkers: true,
        retention: { deleteRunAfterMs: 1000 },
      })
    ).toThrow(/deleteRunAfterMs/);
  });
});

// PURGE_PAGE_LIMIT is the page each maintenance call takes.
it('maintenance pages stay within their bound', async () => {
  const t = fixture();
  const m = maintainer(t.prefix, { deleteRunAfterMs: HOUR });
  await m.turn();
  await Promise.all(
    Array.from({ length: 4 }, () => seed(t, { at: -2 * HOUR, steps: 60 }))
  );
  const pages = await drain(m);
  expect(removedBy(pages, 'deleteRuns')).toBe(4);
  for (const page of pages) {
    expect(page.examined).toBeLessThanOrEqual(PURGE_PAGE_LIMIT);
  }
});
