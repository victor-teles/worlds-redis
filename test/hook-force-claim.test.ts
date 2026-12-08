import { SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM } from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createTestRedis } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  expectRefusal,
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
