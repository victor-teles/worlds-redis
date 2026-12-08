import {
  EntityConflictError,
  RunExpiredError,
  RunNotSupportedError,
  TooEarlyError,
  WorkflowRunNotFoundError,
} from '@workflow/errors';
import {
  ATTRIBUTE_MAX_PER_RUN,
  RATE_EVENT_TYPES,
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_MAX_SUPPORTED,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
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
const world = storageTestWorld('lifecycle');
const redis = createTestRedis();
const create = createOf(world);
const keys = createKeys(keyPrefixOf(world));

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const id = (prefix: string) => `${prefix}_${ulid()}`;
const bytes = (...values: number[]) => new Uint8Array(values);

const stepEvent = (
  eventType: string,
  correlationId: string,
  eventData?: Record<string, unknown>,
  specVersion: number = SPEC9
) => event(eventType, { correlationId, specVersion, eventData });

async function createdStep(runId: string, specVersion: number = SPEC9) {
  const stepId = id('step');
  await create(
    runId,
    stepEvent(
      'step_created',
      stepId,
      { stepName: 'add', input: bytes(1) },
      specVersion
    )
  );
  return stepId;
}

async function startedStep(runId: string) {
  const stepId = await createdStep(runId);
  await create(runId, stepEvent('step_started', stepId, { attempt: 1 }));
  return stepId;
}

describe('run lifecycle', () => {
  it('run_completed ends the run with its output and completedAt', async () => {
    const runId = await createRun(world);
    const result = await create(
      runId,
      event('run_completed', {
        specVersion: SPEC9,
        eventData: { output: bytes(4, 2) },
      })
    );
    expect(result.event?.eventType).toBe('run_completed');
    expect(result.run).toMatchObject({
      status: 'completed',
      output: bytes(4, 2),
    });
    expect(result.run?.completedAt).toBeInstanceOf(Date);
    expect(await world.runs.get(runId)).toEqual(result.run);
  });

  it('run_failed records the error and its errorCode', async () => {
    const runId = await createRun(world);
    const result = await create(
      runId,
      event('run_failed', {
        specVersion: SPEC9,
        eventData: { error: { message: 'boom' }, errorCode: 'USER_ERROR' },
      })
    );
    expect(result.run).toMatchObject({
      status: 'failed',
      error: { message: 'boom' },
      errorCode: 'USER_ERROR',
    });
  });

  it('cancels a pending run, and a second cancel appends without changing the run', async () => {
    const runId = await createRun(world, { started: false });
    const first = await create(
      runId,
      event('run_cancelled', { specVersion: SPEC9 })
    );
    expect(first.run?.status).toBe('cancelled');
    const second = await create(
      runId,
      event('run_cancelled', { specVersion: SPEC9 })
    );
    expect(second.event?.eventType).toBe('run_cancelled');
    expect(second.run).toMatchObject({
      status: 'cancelled',
      completedAt: first.run?.completedAt,
    });
    expect((await logOf(world, runId)).types).toEqual([
      'run_created',
      'run_cancelled',
      'run_cancelled',
    ]);
  });

  it('refuses a terminal transition out of a terminal run (EntityConflictError), writing nothing', async () => {
    const runId = await createRun(world);
    await create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    for (const eventType of ['run_completed', 'run_failed', 'run_cancelled']) {
      const error = await expectRefusal(
        world,
        redis,
        () =>
          create(
            runId,
            event(eventType, { specVersion: SPEC9, eventData: { error: {} } })
          ),
        'EntityConflictError'
      );
      expect(EntityConflictError.is(error)).toBe(true);
    }
  });

  it('refuses any write to a missing run (WorkflowRunNotFoundError), writing nothing', async () => {
    const runId = newRunId();
    for (const data of [
      event('run_completed', { eventData: {} }),
      stepEvent('step_created', id('step'), { stepName: 'a', input: bytes(1) }),
      stepEvent('wait_created', id('wait'), { resumeAt: new Date() }),
      stepEvent('hook_created', id('hook'), { token: `t-${ulid()}` }),
      event('attr_set', { eventData: { changes: [{ key: 'a', value: 'b' }] } }),
    ]) {
      const error = await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'WorkflowRunNotFoundError'
      );
      expect(WorkflowRunNotFoundError.is(error)).toBe(true);
    }
  });

  it('refuses every write to a run of a newer spec version (RunNotSupportedError), writing nothing', async () => {
    const runId = newRunId();
    const newer = SPEC_VERSION_MAX_SUPPORTED + 1;
    await create(
      runId,
      event('run_created', {
        specVersion: newer,
        eventData: { deploymentId: 'd', workflowName: 'wf', input: bytes(1) },
      })
    );
    for (const data of [
      event('run_started', { specVersion: newer }),
      stepEvent('step_created', id('step'), { stepName: 'a', input: bytes(1) }),
    ]) {
      const error = await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'RunNotSupportedError',
        { runSpecVersion: newer, worldSpecVersion: SPEC_VERSION_MAX_SUPPORTED }
      );
      expect(RunNotSupportedError.is(error)).toBe(true);
    }
  });

  it('refuses the rate event types with a 400 on a run below spec 10', async () => {
    // A spec 9 run (rate limits themselves: rate-limits.test.ts).
    const runId = await createRun(world);
    expect(world.capabilities?.rateLimits).toBe(true);
    for (const eventType of RATE_EVENT_TYPES) {
      await expectRefusal(
        world,
        redis,
        () =>
          create(
            runId,
            event(eventType, { correlationId: id('rate'), eventData: {} })
          ),
        'WorkflowWorldError',
        { status: 400 }
      );
    }
  });

  it('refuses event types only the World writes, and unknown ones, with a 400', async () => {
    const runId = await createRun(world);
    for (const data of [
      stepEvent('hook_conflict', id('hook'), { token: 't' }),
      event('noop'),
      event('no_such_event'),
      event('step_created', { eventData: { stepName: 'a', input: bytes(1) } }),
    ]) {
      await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'WorkflowWorldError',
        {
          status: 400,
        }
      );
    }
  });
});

describe('attributes', () => {
  const attrSet = (
    changes: { key: string; value: string | null }[],
    rest: Record<string, unknown> = {}
  ) =>
    event('attr_set', {
      specVersion: SPEC9,
      ...rest,
      eventData: { changes, ...((rest.eventData as object) ?? {}) },
    });

  it('attr_set merges changes, a null value deleting its key', async () => {
    const runId = await createRun(world);
    await create(
      runId,
      attrSet([
        { key: 'team', value: 'a' },
        { key: 'tier', value: 'gold' },
      ])
    );
    const result = await create(
      runId,
      attrSet([
        { key: 'tier', value: null },
        { key: 'region', value: 'eu' },
      ])
    );
    expect(result.event?.eventType).toBe('attr_set');
    expect(result.run?.attributes).toEqual({ team: 'a', region: 'eu' });
    expect((await world.runs.get(runId)).attributes).toEqual({
      team: 'a',
      region: 'eu',
    });
  });

  it('refuses an attr_set past the per-run count (AttributeValidationError), writing nothing', async () => {
    const runId = await createRun(world);
    const full = Array.from({ length: ATTRIBUTE_MAX_PER_RUN }, (_, i) => ({
      key: `k${i}`,
      value: 'v',
    }));
    await create(runId, attrSet(full));
    await expectRefusal(
      world,
      redis,
      () => create(runId, attrSet([{ key: 'one_more', value: 'v' }])),
      'AttributeValidationError'
    );
    // Replacing an existing key keeps the count.
    const replaced = await create(runId, attrSet([{ key: 'k0', value: 'w' }]));
    expect(replaced.run?.attributes?.k0).toBe('w');
  });

  it('refuses an invalid key before any script runs (AttributeValidationError)', async () => {
    const runId = await createRun(world);
    await expectRefusal(
      world,
      redis,
      () => create(runId, attrSet([{ key: '', value: 'v' }])),
      'AttributeValidationError'
    );
  });

  it('refuses attr_set on a finished run (EntityConflictError), writing nothing', async () => {
    const runId = await createRun(world);
    await create(runId, event('run_cancelled', { specVersion: SPEC9 }));
    await expectRefusal(
      world,
      redis,
      () => create(runId, attrSet([{ key: 'a', value: 'b' }])),
      'EntityConflictError'
    );
  });

  it("dedupes a workflow writer's attr_set by correlation id", async () => {
    const runId = await createRun(world);
    const correlationId = id('attr');
    const write = () =>
      create(
        runId,
        attrSet([{ key: 'a', value: 'b' }], {
          correlationId,
          eventData: { writer: { type: 'workflow' } },
        })
      );
    await write();
    await expectRefusal(world, redis, write, 'EntityConflictError');
  });

  it('experimentalSetAttributes merges, enforces the count, and refuses a missing run', async () => {
    const runId = await createRun(world);
    const set = world.runs.experimentalSetAttributes!;
    expect(await set(runId, [{ key: 'a', value: '1' }])).toEqual({
      attributes: { a: '1' },
    });
    expect(
      await set(runId, [
        { key: 'a', value: null },
        { key: 'b', value: '2' },
      ])
    ).toEqual({ attributes: { b: '2' } });
    expect((await world.runs.get(runId)).attributes).toEqual({ b: '2' });
    // No event: it is a direct write.
    expect((await logOf(world, runId)).types).not.toContain('attr_set');

    const full = Array.from({ length: ATTRIBUTE_MAX_PER_RUN }, (_, i) => ({
      key: `k${i}`,
      value: 'v',
    }));
    await expectRefusal(
      world,
      redis,
      () => set(runId, full),
      'AttributeValidationError'
    );
    await expectRefusal(
      world,
      redis,
      () => set(newRunId(), [{ key: 'a', value: '1' }]),
      'WorkflowRunNotFoundError'
    );
  });
});

describe('step lifecycle', () => {
  it('step_created makes a pending step with its input; a second is refused (EntityConflictError)', async () => {
    const runId = await createRun(world);
    const stepId = id('step');
    const created = await create(
      runId,
      stepEvent('step_created', stepId, { stepName: 'add', input: bytes(3) })
    );
    expect(created.step).toMatchObject({
      runId,
      stepId,
      stepName: 'add',
      status: 'pending',
      attempt: 0,
      input: bytes(3),
      specVersion: SPEC9,
    });
    expect(await world.steps.get(runId, stepId)).toEqual(created.step);
    await expectRefusal(
      world,
      redis,
      () =>
        create(
          runId,
          stepEvent('step_created', stepId, {
            stepName: 'add',
            input: bytes(9),
          })
        ),
      'EntityConflictError'
    );
  });

  it('refuses step_created, wait_created and hook_created on a finished run (EntityConflictError)', async () => {
    const runId = await createRun(world);
    await create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    for (const data of [
      stepEvent('step_created', id('step'), { stepName: 'a', input: bytes(1) }),
      stepEvent('wait_created', id('wait'), { resumeAt: new Date() }),
      stepEvent('hook_created', id('hook'), { token: `t-${ulid()}` }),
    ]) {
      await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'EntityConflictError'
      );
    }
  });

  it('step_started runs the step and counts the attempt; step_completed stores the result', async () => {
    const runId = await createRun(world);
    const stepId = await createdStep(runId);
    const started = await create(runId, stepEvent('step_started', stepId));
    expect(started.step).toMatchObject({ status: 'running', attempt: 1 });
    expect(started.step?.startedAt).toBeInstanceOf(Date);
    const completed = await create(
      runId,
      stepEvent('step_completed', stepId, { stepName: 'add', result: bytes(7) })
    );
    expect(completed.step).toMatchObject({
      status: 'completed',
      output: bytes(7),
      startedAt: started.step?.startedAt,
    });
    expect(completed.step?.completedAt).toBeInstanceOf(Date);
    for (const eventType of [
      'step_started',
      'step_completed',
      'step_failed',
      'step_retrying',
    ]) {
      await expectRefusal(
        world,
        redis,
        () =>
          create(
            runId,
            stepEvent(eventType, stepId, {
              stepName: 'add',
              result: bytes(1),
              error: {},
            })
          ),
        'EntityConflictError'
      );
    }
  });

  it('step_failed stores the error', async () => {
    const runId = await createRun(world);
    const stepId = await startedStep(runId);
    const failed = await create(
      runId,
      stepEvent('step_failed', stepId, { error: { message: 'nope' } })
    );
    expect(failed.step).toMatchObject({
      status: 'failed',
      error: { message: 'nope' },
    });
  });

  it('refuses a write to a missing step (WorkflowWorldError), writing nothing', async () => {
    const runId = await createRun(world);
    for (const eventType of [
      'step_started',
      'step_completed',
      'step_failed',
      'step_retrying',
    ]) {
      await expectRefusal(
        world,
        redis,
        () =>
          create(
            runId,
            stepEvent(eventType, id('step'), { error: {}, result: bytes(1) })
          ),
        'WorkflowWorldError',
        { message: expect.stringMatching(/^Step "step_.*" not found$/) }
      );
    }
  });

  it('step_retrying returns the step to pending, and a start before retryAfter is TooEarlyError', async () => {
    const runId = await createRun(world);
    const stepId = await startedStep(runId);
    const retryAfter = new Date(Date.now() + 60_000);
    const retrying = await create(
      runId,
      stepEvent('step_retrying', stepId, {
        error: { message: 'again' },
        retryAfter,
      })
    );
    expect(retrying.step).toMatchObject({
      status: 'pending',
      retryAfter,
      error: { message: 'again' },
    });
    const error = await expectRefusal(
      world,
      redis,
      () => create(runId, stepEvent('step_started', stepId)),
      'TooEarlyError'
    );
    expect(TooEarlyError.is(error)).toBe(true);
    expect((error as TooEarlyError).retryAfter).toBeGreaterThan(50);

    // Retrying again without retryAfter clears it, and the start counts attempt 2.
    await create(runId, stepEvent('step_retrying', stepId, { error: {} }));
    const restarted = await create(runId, stepEvent('step_started', stepId));
    expect(restarted.step).toMatchObject({ status: 'running', attempt: 2 });
    expect(restarted.step).not.toHaveProperty('retryAfter');
  });

  it('on a finished run, refuses step_started and step_retrying (RunExpiredError) but settles a running step', async () => {
    const runId = await createRun(world);
    const pending = await createdStep(runId);
    const running = await startedStep(runId);
    await create(runId, event('run_cancelled', { specVersion: SPEC9 }));
    for (const data of [
      stepEvent('step_started', pending),
      stepEvent('step_retrying', running, { error: {} }),
    ]) {
      const error = await expectRefusal(
        world,
        redis,
        () => create(runId, data),
        'RunExpiredError',
        { status: 410, runId, runStatus: 'cancelled' }
      );
      expect(RunExpiredError.is(error)).toBe(true);
    }
    const settled = await create(
      runId,
      stepEvent('step_completed', running, {
        stepName: 'add',
        result: bytes(1),
      })
    );
    expect(settled.step?.status).toBe('completed');
  });
});

describe('lazy step start', () => {
  const lazy = (stepId: string, specVersion: number, input = bytes(5)) =>
    stepEvent('step_started', stepId, { stepName: 'add', input }, specVersion);

  it('on a spec 9 run, one step_started creates and starts the step', async () => {
    const runId = await createRun(world);
    const stepId = id('step');
    const result = await create(runId, lazy(stepId, SPEC9), {
      inBand: true,
      expectedSeqInBand: 2,
    });
    expect(result.stepCreated).toBe(true);
    expect(result.allocated).toBe(1);
    expect(result.step).toMatchObject({
      status: 'running',
      attempt: 1,
      input: bytes(5),
      stepName: 'add',
    });
    const log = await logOf(world, runId);
    expect(log.types).toEqual(['run_created', 'run_started', 'step_started']);
    expect(log.events[2]?.eventData).toMatchObject({ input: bytes(5) });
    expect(log.snapshot).toEqual({ seq: 3, seqInBand: 3 });
  });

  it('on a spec 8 run, records the creation as its own step_created carrying the input', async () => {
    const runId = await createRun(world, { specVersion: SPEC8 });
    const stepId = id('step');
    const result = await create(runId, lazy(stepId, SPEC8));
    expect(result.stepCreated).toBe(true);
    expect(result.event?.eventType).toBe('step_started');
    expect(result.event?.eventData).not.toHaveProperty('input');
    const log = await logOf(world, runId);
    expect(log.types).toEqual([
      'run_created',
      'run_started',
      'step_created',
      'step_started',
    ]);
    expect(log.events[2]).toMatchObject({
      correlationId: stepId,
      eventData: { stepName: 'add', input: bytes(5) },
    });
    expect(await world.steps.get(runId, stepId)).toMatchObject({
      status: 'running',
      input: bytes(5),
    });
  });

  it('refuses a second lazy start of a step (EntityConflictError), writing nothing', async () => {
    const runId = await createRun(world);
    const stepId = id('step');
    await create(runId, lazy(stepId, SPEC9));
    await expectRefusal(
      world,
      redis,
      () => create(runId, lazy(stepId, SPEC9)),
      'EntityConflictError'
    );
  });

  // Port of world-postgres spec8-step-dedupe at the storage level: a step
  // whose message is delivered several times at once is created once.
  for (const specVersion of [SPEC8, SPEC9]) {
    it(`concurrent lazy starts of one step on a spec ${specVersion} run create it exactly once`, async () => {
      for (let round = 0; round < 5; round++) {
        const runId = await createRun(world, { specVersion });
        const stepId = id('step');
        const { ready, go } = startSignal();
        const racers = Array.from({ length: 10 }, () =>
          ready.then(() => create(runId, lazy(stepId, specVersion)))
        );
        go();
        const outcomes = await Promise.allSettled(racers);
        const won = outcomes.filter(
          (o) => o.status === 'fulfilled' && o.value.stepCreated === true
        );
        const lost = outcomes.filter((o) => o.status === 'rejected');
        expect(won).toHaveLength(1);
        expect(lost).toHaveLength(9);
        for (const o of lost) {
          expect(
            EntityConflictError.is((o as PromiseRejectedResult).reason)
          ).toBe(true);
        }
        const types = (await logOf(world, runId)).types.slice(2);
        expect(types).toEqual(
          specVersion < SPEC9
            ? ['step_created', 'step_started']
            : ['step_started']
        );
        expect((await world.steps.get(runId, stepId)).attempt).toBe(1);
      }
    });
  }
});

describe('waits', () => {
  it('wait_created stores a waiting wait; a second is refused (EntityConflictError)', async () => {
    const runId = await createRun(world);
    const waitId = id('wait');
    const resumeAt = new Date(Date.now() + 60_000);
    const created = await create(
      runId,
      stepEvent('wait_created', waitId, { resumeAt })
    );
    expect(created.wait).toMatchObject({
      waitId: `${runId}-${waitId}`,
      runId,
      status: 'waiting',
      resumeAt,
      specVersion: SPEC9,
    });
    await expectRefusal(
      world,
      redis,
      () => create(runId, stepEvent('wait_created', waitId, { resumeAt })),
      'EntityConflictError'
    );
  });

  it('on a spec 9 run, refuses an out-of-band wait_completed with 409, writing nothing', async () => {
    const runId = await createRun(world);
    const waitId = id('wait');
    await create(
      runId,
      stepEvent('wait_created', waitId, { resumeAt: new Date() })
    );
    await expectRefusal(
      world,
      redis,
      () => create(runId, stepEvent('wait_completed', waitId)),
      'WorkflowWorldError',
      { status: 409, code: 'wait-completion-in-band-only' }
    );
  });

  it('completes a wait in-band once; a second completion is refused', async () => {
    const runId = await createRun(world);
    const waitId = id('wait');
    await create(
      runId,
      stepEvent('wait_created', waitId, { resumeAt: new Date() }),
      {
        inBand: true,
        expectedSeqInBand: 2,
      }
    );
    const completed = await create(runId, stepEvent('wait_completed', waitId), {
      inBand: true,
      expectedSeqInBand: 3,
    });
    expect(completed.wait).toMatchObject({ status: 'completed' });
    expect(completed.wait?.completedAt).toBeInstanceOf(Date);
    await expectRefusal(
      world,
      redis,
      () =>
        create(runId, stepEvent('wait_completed', waitId), {
          inBand: true,
          expectedSeqInBand: 4,
        }),
      'EntityConflictError'
    );
  });

  it('on a spec 8 run, completes a wait out-of-band, and a finished run releases its waits', async () => {
    const runId = await createRun(world, { specVersion: SPEC8 });
    const done = id('wait');
    const left = id('wait');
    for (const waitId of [done, left]) {
      await create(
        runId,
        stepEvent('wait_created', waitId, { resumeAt: new Date() }, SPEC8)
      );
    }
    const completed = await create(
      runId,
      stepEvent('wait_completed', done, undefined, SPEC8)
    );
    expect(completed.wait?.status).toBe('completed');
    // The waits set holds the waits a finished run releases: the open ones.
    expect(await redis.smembers(keys.waits(runId))).toEqual([left]);
    await create(
      runId,
      event('run_completed', { specVersion: SPEC8, eventData: {} })
    );
    expect(await redis.exists(keys.waits(runId), keys.wait(runId, left))).toBe(
      0
    );
    for (const waitId of [left, done]) {
      await expectRefusal(
        world,
        redis,
        () =>
          create(runId, stepEvent('wait_completed', waitId, undefined, SPEC8)),
        'WorkflowWorldError',
        { message: `Wait "${waitId}" not found` }
      );
    }
  });
});

describe('run creation races (port of world-postgres run-creation)', () => {
  it('a duplicate creator preserves the existing first event', async () => {
    const runId = newRunId();
    const eventData = {
      deploymentId: 'dpl_test',
      workflowName: 'run-creation-test',
      input: bytes(1),
    };
    await create(
      runId,
      event('run_started', { specVersion: SPEC8, eventData })
    );
    await expect(
      create(runId, event('run_created', { specVersion: SPEC8, eventData }))
    ).rejects.toSatisfy(EntityConflictError.is);
    expect((await logOf(world, runId)).types).toEqual([
      'run_created',
      'run_started',
    ]);
  });
});
