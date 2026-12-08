import { createHash } from 'node:crypto';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createTestRedis } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  expectRefusal,
  keyPrefixOf,
  logOf,
  startSignal,
  stateOf,
  storageTestWorld,
} from './storage-helpers.js';

const world = storageTestWorld('resume');
const redis = createTestRedis();
const create = createOf(world);

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const digestOf = (bytes: Uint8Array) =>
  createHash('sha256').update(bytes).digest('hex');

async function hookedRun() {
  const runId = await createRun(world);
  const hookId = `hook_${ulid()}`;
  const token = `tok-${ulid()}`;
  await create(
    runId,
    event('hook_created', { correlationId: hookId, eventData: { token } })
  );
  return { runId, hookId, token };
}

const received = (hookId: string, token: string, payload: Uint8Array) =>
  event('hook_received', {
    correlationId: hookId,
    eventData: { token, payload },
  });

describe('hook_received with a resumeId', () => {
  it('declares hookResumeDedup', () => {
    expect(world.capabilities?.hookResumeDedup).toBe(true);
  });

  it('converges a repeat on the committed event, appending nothing, and lists the resumeId', async () => {
    const { runId, hookId, token } = await hookedRun();
    const payload = new Uint8Array([1, 2, 3]);
    const params = {
      resumeId: 'res_1',
      resumePayloadDigest: digestOf(payload),
    };
    const first = await create(runId, received(hookId, token, payload), params);
    expect(first.event).toMatchObject({
      eventType: 'hook_received',
      resumeId: 'res_1',
    });

    const before = await stateOf(redis, keyPrefixOf(world));
    const again = await create(runId, received(hookId, token, payload), params);
    expect(again.event).toEqual(first.event);
    expect(await stateOf(redis, keyPrefixOf(world))).toEqual(before);

    const log = await logOf(world, runId);
    const resumes = log.events.filter((e) => e.eventType === 'hook_received');
    expect(resumes).toEqual([first.event]);
    expect(resumes[0]).toHaveProperty('resumeId', 'res_1');
  });

  it('answers a committed resume after the hook is disposed and the run has ended', async () => {
    const { runId, hookId, token } = await hookedRun();
    const payload = new Uint8Array([9]);
    const params = { resumeId: 'res_late' };
    const first = await create(runId, received(hookId, token, payload), params);
    await create(
      runId,
      event('hook_disposed', { correlationId: hookId, eventData: { token } })
    );
    await create(runId, event('run_completed', { eventData: {} }));
    const again = await create(runId, received(hookId, token, payload), params);
    expect(again.event).toEqual(first.event);
  });

  it('refuses a resumeId reused with different contents with a 422, writing nothing', async () => {
    const { runId, hookId, token } = await hookedRun();
    const other = await create(
      runId,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        eventData: { token: `tok-${ulid()}` },
      })
    );
    const payload = new Uint8Array([1]);
    await create(runId, received(hookId, token, payload), {
      resumeId: 'res_2',
    });
    for (const request of [
      // Another payload.
      received(hookId, token, new Uint8Array([2])),
      // Another hook.
      received(
        other.hook?.hookId as string,
        other.hook?.token as string,
        payload
      ),
    ]) {
      await expectRefusal(
        world,
        redis,
        () => create(runId, request, { resumeId: 'res_2' }),
        'WorkflowWorldError',
        { status: 422 }
      );
    }
  });

  it('refuses a digest that does not match the payload with a 422, writing nothing', async () => {
    const { runId, hookId, token } = await hookedRun();
    await expectRefusal(
      world,
      redis,
      () =>
        create(runId, received(hookId, token, new Uint8Array([1])), {
          resumeId: 'res_3',
          resumePayloadDigest: digestOf(new Uint8Array([2])),
        }),
      'WorkflowWorldError',
      { status: 422 }
    );
  });

  it('commits one event for concurrent writes of one resumeId', async () => {
    const { runId, hookId, token } = await hookedRun();
    const payload = new Uint8Array([7]);
    const { ready, go } = startSignal();
    const writes = Array.from({ length: 8 }, () =>
      ready.then(() =>
        create(runId, received(hookId, token, payload), {
          resumeId: 'res_race',
        })
      )
    );
    go();
    const results = await Promise.all(writes);
    const ids = new Set(results.map((r) => r.event?.eventId));
    expect(ids.size).toBe(1);
    const log = await logOf(world, runId);
    expect(
      log.events.filter((e) => e.eventType === 'hook_received')
    ).toHaveLength(1);
  });

  it('appends a separate event for each distinct resumeId', async () => {
    const { runId, hookId, token } = await hookedRun();
    const payload = new Uint8Array([1]);
    const a = await create(runId, received(hookId, token, payload), {
      resumeId: 'res_a',
    });
    const b = await create(runId, received(hookId, token, payload), {
      resumeId: 'res_b',
    });
    expect(a.event?.eventId).not.toBe(b.event?.eventId);
  });
});
