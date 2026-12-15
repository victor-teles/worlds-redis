import { HookNotFoundError, RunExpiredError } from '@workflow/errors';
import {
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  startHookId,
} from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
import { RUN_FINISH_RELEASE_LIMIT } from '../src/lua/hooks.js';
import { createTestRedis, newRunId } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  expectRefusal,
  keyPrefixOf,
  logOf,
  startSignal,
  storageTestWorld,
} from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const SPEC8 = SPEC_VERSION_CURRENT;
const DAY_MS = 24 * 60 * 60 * 1000;
const world = storageTestWorld('hooks');
const redis = createTestRedis();
const create = createOf(world);
const keys = createKeys(keyPrefixOf(world));

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const id = (prefix: string) => `${prefix}_${ulid()}`;
const newToken = (label = 'tok') => `${label}-${ulid()}`;

const hookCreated = (
  hookId: string,
  eventData: Record<string, unknown>,
  specVersion = SPEC9
) => event('hook_created', { correlationId: hookId, specVersion, eventData });

async function claim(
  runId: string,
  token: string,
  extra: Record<string, unknown> = {}
) {
  const hookId = id('hook');
  const result = await create(runId, hookCreated(hookId, { token, ...extra }));
  return { hookId, result };
}

describe('hook_created', () => {
  it('creates a hook that get, getByToken and list return', async () => {
    const runId = await createRun(world);
    const token = newToken();
    const { hookId, result } = await claim(runId, token, {
      metadata: { kind: 'approval' },
      isWebhook: true,
    });
    expect(result.event?.eventType).toBe('hook_created');
    expect(result.hook).toMatchObject({
      runId,
      hookId,
      token,
      metadata: { kind: 'approval' },
      isWebhook: true,
      isSystem: false,
      specVersion: SPEC9,
    });
    expect(await world.hooks.get(hookId)).toEqual(result.hook);
    expect(await world.hooks.getByToken(token)).toEqual(result.hook);
    expect((await world.hooks.list({ runId })).data).toEqual([result.hook]);
    // resolveData 'none' drops the metadata.
    expect(
      await world.hooks.get(hookId, { resolveData: 'none' })
    ).not.toHaveProperty('metadata');
  });

  it('refuses a second hook_created for one hook id (EntityConflictError), writing nothing', async () => {
    const runId = await createRun(world);
    const { hookId } = await claim(runId, newToken());
    await expectRefusal(
      world,
      redis,
      () => create(runId, hookCreated(hookId, { token: newToken() })),
      'EntityConflictError'
    );
  });

  it('refuses a request no state could make valid with a 400, writing nothing', async () => {
    const runId = await createRun(world);
    for (const data of [
      hookCreated(id('hook'), {}),
      hookCreated(id('hook'), { token: '' }),
      hookCreated(startHookId(runId), { token: newToken() }),
      hookCreated(id('hook'), {
        token: newToken(),
        tokenRetentionUntil: new Date(Date.now() + 31 * DAY_MS),
      }),
      hookCreated(id('hook'), {
        token: newToken(),
        tokenRetentionUntil: 'not a date',
      }),
    ]) {
      await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'WorkflowWorldError',
        { status: 400 }
      );
    }
  });

  it('declares hook retention', () => {
    expect(world.capabilities?.hookRetention).toEqual({ active: true });
  });

  it('accepts a retention of up to 30 days', async () => {
    const runId = await createRun(world);
    const tokenRetentionUntil = new Date(Date.now() + 29 * DAY_MS);
    const { result } = await claim(runId, newToken(), { tokenRetentionUntil });
    expect(result.hook?.tokenRetentionUntil).toEqual(tokenRetentionUntil);
  });
});

describe('hook_conflict', () => {
  it('commits a hook_conflict naming the live owner in place of the hook_created', async () => {
    const token = newToken();
    const owner = await createRun(world);
    const { hookId } = await claim(owner, token);
    const claimant = await createRun(world);
    const hookIdB = id('hook');
    const result = await create(
      claimant,
      hookCreated(hookIdB, { token, metadata: { x: 1 } }),
      {
        inBand: true,
        expectedSeqInBand: 2,
        sinceCursor: 'evnt_00000000000000000000000002',
      }
    );
    expect(result.event).toMatchObject({
      eventType: 'hook_conflict',
      correlationId: hookIdB,
      eventData: { token, conflictingRunId: owner },
    });
    expect(result.hook).toBeUndefined();
    expect(result.allocated).toBe(1);
    // The delta after the cursor is the conflict itself.
    expect(result.events).toEqual([result.event]);
    const log = await logOf(world, claimant);
    expect(log.events.at(-1)).toEqual(result.event);
    expect(log.snapshot).toEqual({ seq: 3, seqInBand: 3 });
    // The owner keeps the token; the claimant has no hook.
    expect((await world.hooks.getByToken(token)).hookId).toBe(hookId);
    await expect(world.hooks.get(hookIdB)).rejects.toSatisfy(
      HookNotFoundError.is
    );
    expect((await world.hooks.list({ runId: claimant })).data).toEqual([]);
  });

  it('conflicts with the same run holding the token under another hook id', async () => {
    const runId = await createRun(world);
    const token = newToken();
    await claim(runId, token);
    const { result } = await claim(runId, token);
    expect(result.event).toMatchObject({
      eventType: 'hook_conflict',
      eventData: { token, conflictingRunId: runId },
    });
  });

  // Port of world-postgres hook-token-claim.
  const CLAIMANTS = 12;
  const ROUNDS = 5;

  async function claimAtOnce(token: string, runIds: string[]) {
    const { ready, go } = startSignal();
    const claims = runIds.map((runId) =>
      ready.then(() =>
        create(runId, hookCreated(id('hook'), { token }), {
          inBand: true,
          expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION + 1,
        })
      )
    );
    go();
    return Promise.all(claims);
  }

  const runs = (n: number) =>
    Promise.all(Array.from({ length: n }, () => createRun(world)));

  it('many runs racing for one token: one hook_created, every other run a hook_conflict naming the owner', async () => {
    for (let round = 0; round < ROUNDS; round++) {
      const token = newToken('race');
      const runIds = await runs(CLAIMANTS);
      const results = await claimAtOnce(token, runIds);

      const created = results.filter(
        (r) => r.event?.eventType === 'hook_created'
      );
      const conflicts = results.filter(
        (r) => r.event?.eventType === 'hook_conflict'
      );
      expect(created).toHaveLength(1);
      expect(conflicts).toHaveLength(CLAIMANTS - 1);
      expect(results.filter((r) => r.hook !== undefined)).toHaveLength(1);
      const owner = created[0]!;
      for (const conflict of conflicts) {
        expect(conflict.event?.eventData).toEqual({
          token,
          conflictingRunId: owner.event?.runId,
        });
      }
      const delivered = await world.hooks.getByToken(token);
      expect(delivered).toMatchObject({
        runId: owner.event?.runId,
        hookId: owner.hook?.hookId,
      });
      // Exactly one hook holds the token across every claimant.
      const held = (
        await Promise.all(runIds.map((runId) => world.hooks.list({ runId })))
      ).flatMap((page) => page.data);
      expect(held).toHaveLength(1);
    }
  });

  it('many runs reclaiming the token of a finished run leave one owner', async () => {
    for (let round = 0; round < ROUNDS; round++) {
      const token = newToken('reclaim');
      const previous = await createRun(world);
      await claim(previous, token);
      await create(
        previous,
        event('run_completed', {
          specVersion: SPEC9,
          eventData: { output: new Uint8Array([2]) },
        })
      );
      const runIds = await runs(CLAIMANTS);
      const results = await claimAtOnce(token, runIds);

      const created = results.filter(
        (r) => r.event?.eventType === 'hook_created'
      );
      expect(created).toHaveLength(1);
      const owner = created[0]!.event!.runId;
      expect((await world.hooks.getByToken(token)).runId).toBe(owner);
      for (const r of results) {
        if (r === created[0]) continue;
        expect(r.event).toMatchObject({
          eventType: 'hook_conflict',
          eventData: { conflictingRunId: owner },
        });
      }
    }
  });
});

describe('hook_received', () => {
  it('records a delivery to a live hook', async () => {
    const runId = await createRun(world);
    const { hookId } = await claim(runId, newToken());
    const result = await create(
      runId,
      event('hook_received', {
        correlationId: hookId,
        specVersion: SPEC9,
        eventData: { payload: new Uint8Array([8]) },
      })
    );
    expect(result.event).toMatchObject({
      eventType: 'hook_received',
      correlationId: hookId,
      eventData: { payload: new Uint8Array([8]) },
    });
  });

  it('refuses a delivery to a hook the run does not have (HookNotFoundError), writing nothing', async () => {
    const runId = await createRun(world);
    const other = await createRun(world);
    const { hookId } = await claim(other, newToken());
    for (const correlationId of [id('hook'), hookId]) {
      const error = await expectRefusal(
        world,
        redis,
        () =>
          create(
            runId,
            event('hook_received', {
              correlationId,
              specVersion: SPEC9,
              eventData: { payload: 1 },
            })
          ),
        'HookNotFoundError'
      );
      expect(HookNotFoundError.is(error)).toBe(true);
    }
  });

  it('refuses a delivery to a retained hook of a finished run (RunExpiredError), writing nothing', async () => {
    const runId = await createRun(world);
    const { hookId } = await claim(runId, newToken(), {
      tokenRetentionUntil: new Date(Date.now() + DAY_MS),
    });
    await create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    const error = await expectRefusal(
      world,
      redis,
      () =>
        create(
          runId,
          event('hook_received', {
            correlationId: hookId,
            specVersion: SPEC9,
            eventData: { payload: 1 },
          })
        ),
      'RunExpiredError',
      { runId, runStatus: 'completed' }
    );
    expect(RunExpiredError.is(error)).toBe(true);
  });
});

describe('hook_disposed and terminal cleanup', () => {
  it('hook_disposed deletes the hook and frees its token at once', async () => {
    const runId = await createRun(world);
    const token = newToken();
    const { hookId } = await claim(runId, token, {
      tokenRetentionUntil: new Date(Date.now() + DAY_MS),
    });
    const disposed = await create(
      runId,
      event('hook_disposed', { correlationId: hookId, specVersion: SPEC9 })
    );
    expect(disposed.event?.eventType).toBe('hook_disposed');
    await expect(world.hooks.get(hookId)).rejects.toSatisfy(
      HookNotFoundError.is
    );
    await expect(world.hooks.getByToken(token)).rejects.toSatisfy(
      HookNotFoundError.is
    );
    expect(await redis.exists(keys.hookToken(token))).toBe(0);
    // A second dispose is refused; another run can now claim the token.
    await expectRefusal(
      world,
      redis,
      () =>
        create(
          runId,
          event('hook_disposed', { correlationId: hookId, specVersion: SPEC9 })
        ),
      'EntityConflictError'
    );
    const next = await createRun(world);
    expect((await claim(next, token)).result.event?.eventType).toBe(
      'hook_created'
    );
  });

  it('a finished run deletes its unretained hooks and frees their tokens', async () => {
    for (const end of ['run_completed', 'run_failed', 'run_cancelled']) {
      const runId = await createRun(world);
      const token = newToken();
      const { hookId } = await claim(runId, token, {
        // A retention already over counts as none.
        tokenRetentionUntil: new Date(Date.now() - 1000),
      });
      const plain = await claim(runId, newToken());
      await create(
        runId,
        event(end, { specVersion: SPEC9, eventData: { error: {} } })
      );
      for (const gone of [hookId, plain.hookId]) {
        await expect(world.hooks.get(gone)).rejects.toSatisfy(
          HookNotFoundError.is
        );
        expect(await redis.exists(keys.hook(runId, gone))).toBe(0);
      }
      expect((await world.hooks.list({ runId })).data).toEqual([]);
      expect(await redis.exists(keys.hookToken(token))).toBe(0);
      const next = await createRun(world);
      expect((await claim(next, token)).result.event?.eventType).toBe(
        'hook_created'
      );
    }
  });

  it('a retained hook of a finished run keeps its token until the retention ends', async () => {
    const runId = await createRun(world);
    const token = newToken();
    const retainedMs = 1500;
    const { hookId } = await claim(runId, token, {
      tokenRetentionUntil: new Date(Date.now() + retainedMs),
    });
    await create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    // Still readable, and a claim conflicts naming the finished run.
    expect((await world.hooks.getByToken(token)).hookId).toBe(hookId);
    expect((await world.hooks.list({ runId })).data).toHaveLength(1);
    const claimant = await createRun(world);
    const { result } = await claim(claimant, token);
    expect(result.event).toMatchObject({
      eventType: 'hook_conflict',
      eventData: { conflictingRunId: runId },
    });
    // Once the retention ends, reads skip the hook…
    await expect
      .poll(
        () =>
          world.hooks.getByToken(token).then(
            () => 'live',
            (error: unknown) => (HookNotFoundError.is(error) ? 'gone' : error)
          ),
        { timeout: retainedMs + 3000, interval: 100 }
      )
      .toBe('gone');
    await expect(world.hooks.get(hookId)).rejects.toSatisfy(
      HookNotFoundError.is
    );
    expect((await world.hooks.list({ runId })).data).toEqual([]);
    // …and the next claim clears it and takes the token.
    const taken = await claim(claimant, token);
    expect(taken.result.event?.eventType).toBe('hook_created');
    expect(await redis.exists(keys.hook(runId, hookId))).toBe(0);
    expect((await world.hooks.getByToken(token)).runId).toBe(claimant);
  });
});

describe('hook reads', () => {
  it('lists live hooks only, by run or across runs, paged by hook id both ways', async () => {
    const runId = await createRun(world, { specVersion: SPEC8 });
    const hookIds: string[] = [];
    for (let i = 0; i < 5; i++) {
      const hookId = id('hook');
      hookIds.push(hookId);
      await create(runId, hookCreated(hookId, { token: newToken() }, SPEC8));
    }
    // Pages run in hook id order (ULIDs from one millisecond need not be).
    hookIds.sort();
    const first = await world.hooks.list({ runId, pagination: { limit: 2 } });
    expect(first.data.map((h) => h.hookId)).toEqual(hookIds.slice(0, 2));
    expect(first.hasMore).toBe(true);
    const rest = await world.hooks.list({
      runId,
      pagination: { cursor: first.cursor! },
    });
    expect(rest.data.map((h) => h.hookId)).toEqual(hookIds.slice(2));
    expect(rest.hasMore).toBe(false);
    const desc = await world.hooks.list({
      runId,
      pagination: { sortOrder: 'desc', limit: 3 },
    });
    expect(desc.data.map((h) => h.hookId)).toEqual(hookIds.slice(2).reverse());

    // The global list includes them and skips a finished run's hooks.
    const finished = await createRun(world);
    const { hookId: deadHook } = await claim(finished, newToken());
    await create(finished, event('run_cancelled', { specVersion: SPEC9 }));
    const all: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await world.hooks.list({
        pagination: { cursor, limit: 50 },
      });
      all.push(...page.data.map((h) => h.hookId));
      cursor = page.hasMore ? (page.cursor ?? undefined) : undefined;
    } while (cursor);
    expect(all).toEqual(expect.arrayContaining(hookIds));
    expect(all).not.toContain(deadHook);
  });

  it('answers HookNotFoundError for an unknown hook id or token', async () => {
    await expect(world.hooks.get(id('hook'))).rejects.toSatisfy(
      HookNotFoundError.is
    );
    await expect(world.hooks.getByToken(newToken())).rejects.toSatisfy(
      HookNotFoundError.is
    );
    expect((await world.hooks.list({ runId: newRunId() })).data).toEqual([]);
  });
});

describe('hook list pages over unreadable hooks', () => {
  /** Every hook id a list returns, following cursors as the CLI does. */
  async function listAll(
    w: typeof world,
    params: { runId?: string; sortOrder?: 'asc' | 'desc'; limit: number }
  ) {
    const ids: string[] = [];
    const cursors = new Set<string>();
    let emptyPages = 0;
    let cursor: string | undefined;
    for (;;) {
      const page = await w.hooks.list({
        runId: params.runId,
        pagination: {
          cursor,
          limit: params.limit,
          sortOrder: params.sortOrder,
        },
      });
      expect(page.data.length).toBeLessThanOrEqual(params.limit);
      ids.push(...page.data.map((h) => h.hookId));
      if (!page.hasMore) return { ids, emptyPages };
      if (page.data.length === 0) emptyPages++;
      // @workflow/cli's fetchAllPages refuses a missing or repeated cursor.
      expect(page.cursor).toBeTruthy();
      expect(cursors.has(page.cursor!)).toBe(false);
      cursors.add(page.cursor!);
      cursor = page.cursor!;
    }
  }

  it('pages both ways, globally and by run, across sparse indexes, returning each readable hook once', async () => {
    const sparse = storageTestWorld('hooksparse');
    const sk = createKeys(keyPrefixOf(sparse));
    const sparseCreate = createOf(sparse);
    try {
      // 6,000 hooks of a finished run whose release an earlier version
      // left to nobody: indexed, unreadable, and queued for no cleanup.
      const done = await createRun(sparse);
      const pad = (i: number) => String(i).padStart(5, '0');
      await Promise.all(
        Array.from({ length: 6000 }, (_, i) =>
          sparseCreate(
            done,
            hookCreated(`hook_m${pad(i)}`, { token: newToken() })
          )
        )
      );
      await sparseCreate(
        done,
        event('run_completed', { specVersion: SPEC9, eventData: {} })
      );
      await redis.del(sk.runCleanups(), sk.runCleanup(done));
      expect(await redis.zcard(sk.hooks())).toBe(
        6000 - RUN_FINISH_RELEASE_LIMIT
      );
      // Readable hooks at both ends and in the middle.
      const active = await createRun(sparse);
      const readable = ['hook_a', 'hook_m03000a', 'hook_z'];
      for (const hookId of readable) {
        await sparseCreate(active, hookCreated(hookId, { token: newToken() }));
      }
      for (const sortOrder of ['asc', 'desc'] as const) {
        const expected =
          sortOrder === 'asc' ? readable : [...readable].reverse();
        for (const limit of [1, 2, 1000]) {
          const global = await listAll(sparse, { sortOrder, limit });
          expect(global.ids).toEqual(expected);
          expect(global.emptyPages).toBe(0);
          const byRun = await listAll(sparse, {
            runId: active,
            sortOrder,
            limit,
          });
          expect(byRun.ids).toEqual(expected);
          expect(
            (await listAll(sparse, { runId: done, sortOrder, limit })).ids
          ).toEqual([]);
        }
      }
      // A full page stops before the next readable hook, never past it.
      const first = await sparse.hooks.list({ pagination: { limit: 1 } });
      expect(first.data.map((h) => h.hookId)).toEqual(['hook_a']);
      const second = await sparse.hooks.list({
        pagination: { limit: 1, cursor: first.cursor! },
      });
      expect(second.data.map((h) => h.hookId)).toEqual(['hook_m03000a']);
      expect(second.hasMore).toBe(true);

      // The dashboard hides navigation when the page is empty. Leave only
      // the middle hook visible so both ends require multiple Lua slices.
      for (const hookId of ['hook_a', 'hook_z']) {
        await sparseCreate(
          active,
          event('hook_disposed', { correlationId: hookId })
        );
      }
      for (const sortOrder of ['asc', 'desc'] as const) {
        const page = await sparse.hooks.list({
          pagination: { sortOrder, limit: 1 },
        });
        expect(page.data.map((h) => h.hookId)).toEqual(['hook_m03000a']);
        expect(page.hasMore).toBe(false);
      }

      // Maintenance's backfill deletes the leftovers; one page then does.
      for (;;) {
        if ((await sparse.runMaintenance()).status === 'idle') break;
      }
      expect(await redis.zcard(sk.hooks())).toBe(1);
      expect(await redis.zcard(sk.runHooks(done))).toBe(0);
      const all = await sparse.hooks.list({ pagination: { limit: 10 } });
      expect(all.data.map((h) => h.hookId)).toEqual(['hook_m03000a']);
      expect(all.hasMore).toBe(false);
    } finally {
      await sparse.close();
    }
  }, 60_000);
});
