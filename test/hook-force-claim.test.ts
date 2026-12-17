import { SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM } from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
import { MAINTENANCE_PAGE_LIMIT } from '../src/lua/hooks.js';
import { createTestRedis } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  expectRefusal,
  keyPrefixOf,
  logOf,
  storageTestWorld,
} from './storage-helpers.js';

const world = storageTestWorld('force');
const redis = createTestRedis();
const create = createOf(world);
const HOUR_MS = 60 * 60 * 1000;

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const newToken = () => `tok-${ulid()}`;
const newHookId = () => `hook_${ulid()}`;

async function createHook(
  runId: string,
  token: string,
  extra: Record<string, unknown> = {}
) {
  const hookId = newHookId();
  const result = await create(
    runId,
    event('hook_created', {
      correlationId: hookId,
      eventData: { token, ...extra },
    })
  );
  return { hookId, result };
}

const received = (hookId: string, token: string) =>
  event('hook_received', {
    correlationId: hookId,
    eventData: { token, payload: new Uint8Array([1]) },
  });

describe('hook_created with force', () => {
  it('declares hookForceClaim', () => {
    expect(world.capabilities?.hookForceClaim).toBe(true);
  });

  it('takes the token from a running victim: disposal in its log, claimedFrom on the claimer', async () => {
    const token = newToken();
    const victim = await createRun(world, { workflowName: 'victimWf' });
    const { hookId: victimHook } = await createHook(victim, token);
    const claimer = await createRun(world);

    const { hookId, result } = await createHook(claimer, token, {
      force: true,
    });
    const claimedFrom = {
      runId: victim,
      hookId: victimHook,
      workflowName: 'victimWf',
      deploymentId: 'dpl_test',
      runSpecVersion: 9,
    };
    expect(result.event?.eventType).toBe('hook_created');
    expect(result.event?.eventData).toMatchObject({
      token,
      force: true,
      forceClaimedFrom: claimedFrom,
    });
    expect(result.hook).toMatchObject({ runId: claimer, hookId, claimedFrom });
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: claimer,
      hookId,
    });
    await expect(world.hooks.get(victimHook)).rejects.toMatchObject({
      name: 'HookNotFoundError',
    });
    // The claimer's event reads back as created.
    const claimerLog = await logOf(world, claimer);
    expect(claimerLog.events.at(-1)).toEqual(result.event);

    // The victim's log is told, against its own hook id.
    const victimLog = await logOf(world, victim);
    expect(victimLog.events.at(-1)).toMatchObject({
      eventType: 'hook_disposed',
      correlationId: victimHook,
      eventData: { token, forceClaimedBy: { runId: claimer, hookId } },
    });

    // A delivery to the victim is redirected to the new owner, writing
    // nothing, on the plain path and on the resumeId path alike.
    for (const params of [undefined, { resumeId: 'res_victim' }]) {
      await expectRefusal(
        world,
        redis,
        () => create(victim, received(victimHook, token), params),
        'HookForceClaimedError',
        { token, claimedByRunId: claimer, claimedByHookId: hookId }
      );
    }
  });

  it('ignores a dangling token instead of disposing a missing hook on an active run', async () => {
    const keys = createKeys(keyPrefixOf(world));
    const victim = await createRun(world);
    const token = newToken();
    const hookId = newHookId();
    const before = await logOf(world, victim);
    const work = await redis.hgetall(keys.orchestration(victim));
    await redis.hset(keys.hookToken(token), { runId: victim, hookId });
    const owner = await createRun(world);
    const { result } = await createHook(owner, token, { force: true });
    expect(result.event?.eventType).toBe('hook_created');
    expect(result.event?.eventData).not.toHaveProperty('forceClaimedFrom');
    expect(await logOf(world, victim)).toEqual(before);
    expect(await redis.hgetall(keys.orchestration(victim))).toEqual(work);
    expect(await redis.exists(keys.claimed(victim, hookId))).toBe(0);
    expect(await world.hooks.getByToken(token)).toMatchObject({ runId: owner });
  });

  it('names the end of a chain of takeovers', async () => {
    const token = newToken();
    const first = await createRun(world);
    const { hookId: firstHook } = await createHook(first, token);
    const second = await createRun(world);
    await createHook(second, token, { force: true });
    const third = await createRun(world);
    const { hookId: thirdHook } = await createHook(third, token, {
      force: true,
    });
    await expectRefusal(
      world,
      redis,
      () => create(first, received(firstHook, token)),
      'HookForceClaimedError',
      { claimedByRunId: third, claimedByHookId: thirdHook }
    );
  });

  it('takes a token a finished victim retains, without writing to its log', async () => {
    const token = newToken();
    const victim = await createRun(world);
    const { hookId: victimHook } = await createHook(victim, token, {
      tokenRetentionUntil: new Date(Date.now() + HOUR_MS),
    });
    await create(victim, event('run_completed', { eventData: {} }));
    const victimLog = await logOf(world, victim);
    // Retained: an unforced claim still conflicts.
    const claimer = await createRun(world);
    const { result: conflict } = await createHook(claimer, token);
    expect(conflict.event?.eventType).toBe('hook_conflict');

    const { hookId, result } = await createHook(claimer, token, {
      force: true,
    });
    expect(result.event?.eventType).toBe('hook_created');
    expect(result.hook?.claimedFrom).toEqual({
      runId: victim,
      hookId: victimHook,
    });
    expect(await logOf(world, victim)).toEqual(victimLog);
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: claimer,
      hookId,
    });
  });

  it('declines to take from a running victim below the force-claim spec', async () => {
    const token = newToken();
    const victim = await createRun(world, {
      specVersion: SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM - 1,
    });
    const { hookId: victimHook } = await createHook(victim, token);
    const victimLog = await logOf(world, victim);
    const claimer = await createRun(world);

    const { result } = await createHook(claimer, token, { force: true });
    expect(result.event?.eventType).toBe('hook_conflict');
    expect(result.event?.eventData).toEqual({
      token,
      conflictingRunId: victim,
      forceRefusedReason: 'victim-spec-version',
    });
    expect(result.hook).toBeUndefined();
    expect(await logOf(world, victim)).toEqual(victimLog);
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: victim,
      hookId: victimHook,
    });
  });

  it('creates an ordinary hook when the token is free', async () => {
    const runId = await createRun(world);
    const { result } = await createHook(runId, newToken(), { force: true });
    expect(result.event?.eventType).toBe('hook_created');
    expect(result.event?.eventData).not.toHaveProperty('forceClaimedFrom');
    expect(result.hook).not.toHaveProperty('claimedFrom');
  });
});

describe('reaping beside claims, reassignment and disposal', () => {
  const keys = createKeys(keyPrefixOf(world));
  const member = (runId: string, hookId: string) =>
    JSON.stringify([runId, hookId]);
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
  const reap = async () => {
    for (;;) {
      const turn = await world.runMaintenance();
      for (const page of turn.pages) {
        expect(page.examined).toBeLessThanOrEqual(MAINTENANCE_PAGE_LIMIT);
      }
      if (turn.status === 'idle') return;
    }
  };

  /** A finished run holding `token` until `retainMs` from now. */
  async function retainedVictim(token: string, retainMs: number) {
    const victim = await createRun(world);
    const { hookId } = await createHook(victim, token, {
      tokenRetentionUntil: new Date(Date.now() + retainMs),
    });
    await create(victim, event('run_completed', { eventData: {} }));
    expect(
      await redis.zscore(keys.hookExpiry(), member(victim, hookId))
    ).not.toBeNull();
    return { victim, hookId };
  }

  it('a reclaim racing two reapers past the retention leaves one owner and deletes only the old hook', async () => {
    const token = newToken();
    const { victim, hookId: victimHook } = await retainedVictim(token, 300);
    const claimer = await createRun(world);
    await sleep(400);
    const victimLog = await logOf(world, victim);
    const hookId = newHookId();
    const [claimed] = await Promise.all([
      create(
        claimer,
        event('hook_created', {
          correlationId: hookId,
          eventData: { token, force: true },
        })
      ),
      reap(),
      reap(),
    ]);
    // The token was free (not live): an ordinary creation, whichever ran first.
    expect(claimed.event?.eventType).toBe('hook_created');
    expect(claimed.event?.eventData).not.toHaveProperty('forceClaimedFrom');
    await reap();
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: claimer,
      hookId,
    });
    expect(await redis.hgetall(keys.hookToken(token))).toEqual({
      runId: claimer,
      hookId,
    });
    expect(await redis.exists(keys.hook(victim, victimHook))).toBe(0);
    expect(
      await redis.zscore(keys.hookExpiry(), member(victim, victimHook))
    ).toBeNull();
    expect(await logOf(world, victim)).toEqual(victimLog);
    expect((await logOf(world, claimer)).events.at(-1)).toEqual(claimed.event);
  });

  it('deleting a released hook never takes a later owner of its id or token', async () => {
    const token = newToken();
    const { victim, hookId } = await retainedVictim(token, 300);
    await sleep(400);
    const victimLog = await logOf(world, victim);
    // Simulate a legacy row with no expiry index, before backfill.
    await redis.zrem(keys.hookExpiry(), member(victim, hookId));
    // Another run reuses the hook id with a token of its own.
    const owner = await createRun(world);
    const ownerToken = newToken();
    const reused = await create(
      owner,
      event('hook_created', {
        correlationId: hookId,
        eventData: { token: ownerToken },
      })
    );
    expect(reused.event?.eventType).toBe('hook_created');
    expect(await redis.exists(keys.hookToken(token))).toBe(0);
    expect(await redis.zscore(keys.runHooks(victim), hookId)).toBeNull();
    // And, as a damaged index could, the old token names that hook.
    await redis.hset(keys.hookToken(token), { runId: owner, hookId });
    await reap();
    expect(await redis.exists(keys.hook(victim, hookId))).toBe(0);
    expect(await redis.get(keys.hookId(hookId))).toBe(owner);
    expect(await redis.zscore(keys.hooks(), hookId)).toBe('0');
    expect(await redis.hget(keys.hookToken(token), 'runId')).toBe(owner);
    await expect(world.hooks.getByToken(token)).rejects.toMatchObject({
      name: 'HookNotFoundError',
    });
    const other = await createRun(world);
    const takeover = await createHook(other, token, { force: true });
    expect(takeover.result.hook?.claimedFrom).toBeUndefined();
    await expect(
      create(
        other,
        event('hook_created', {
          correlationId: hookId,
          eventData: { token: newToken() },
        })
      )
    ).rejects.toThrow(/already created/);
    expect(await world.hooks.get(hookId)).toMatchObject({
      runId: owner,
      token: ownerToken,
    });
    expect(await world.hooks.getByToken(ownerToken)).toMatchObject({
      runId: owner,
      hookId,
    });
    expect(await logOf(world, victim)).toEqual(victimLog);
    expect((await logOf(world, owner)).events.at(-1)).toEqual(reused.event);
  });

  it('a disposal racing a reaper: retained, it disposes; released, it was already disposed', async () => {
    const kept = newToken();
    const retained = await retainedVictim(kept, HOUR_MS);
    const [disposed] = await Promise.all([
      create(
        retained.victim,
        event('hook_disposed', { correlationId: retained.hookId })
      ),
      reap(),
    ]);
    expect(disposed.event?.eventType).toBe('hook_disposed');
    expect(await redis.exists(keys.hookToken(kept))).toBe(0);
    expect(
      await redis.zscore(
        keys.hookExpiry(),
        member(retained.victim, retained.hookId)
      )
    ).toBeNull();

    const lapsed = newToken();
    const released = await retainedVictim(lapsed, 300);
    await sleep(400);
    const log = await logOf(world, released.victim);
    const [refusal] = await Promise.all([
      create(
        released.victim,
        event('hook_disposed', { correlationId: released.hookId })
      ).then(
        () => undefined,
        (error: Error) => error
      ),
      reap(),
    ]);
    expect(refusal?.name).toBe('EntityConflictError');
    expect(await logOf(world, released.victim)).toEqual(log);
    await reap();
    expect(
      await redis.exists(keys.hook(released.victim, released.hookId))
    ).toBe(0);
    expect(await redis.exists(keys.hookToken(lapsed))).toBe(0);
  });

  it('a running owner past its retention survives reaping until a forced claim takes its hook', async () => {
    const token = newToken();
    const victim = await createRun(world, { workflowName: 'victimWf' });
    const { hookId: victimHook } = await createHook(victim, token, {
      tokenRetentionUntil: new Date(Date.now() + 200),
    });
    const claimer = await createRun(world);
    await sleep(300);
    await reap();
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: victim,
      hookId: victimHook,
    });
    const { result: conflict } = await createHook(claimer, token);
    expect(conflict.event?.eventType).toBe('hook_conflict');

    const { hookId, result } = await createHook(claimer, token, {
      force: true,
    });
    expect(result.event?.eventData).toMatchObject({
      forceClaimedFrom: { runId: victim, hookId: victimHook },
    });
    await reap();
    expect(await world.hooks.getByToken(token)).toMatchObject({
      runId: claimer,
      hookId,
    });
    expect((await logOf(world, victim)).events.at(-1)).toMatchObject({
      eventType: 'hook_disposed',
      correlationId: victimHook,
      eventData: { token, forceClaimedBy: { runId: claimer, hookId } },
    });
    // The claimer's own finish keeps nothing: its token goes too.
    await create(claimer, event('run_completed', { eventData: {} }));
    expect(await redis.exists(keys.hookToken(token))).toBe(0);
  });
});
