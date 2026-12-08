import {
  EntityConflictError,
  InBandSupersededError,
  RunExpiredError,
  WorkflowRunNotFoundError,
} from '@workflow/errors';
import {
  eventIdToSlot,
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  slotToEventId,
} from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { encode } from '../src/codec.js';
import { createScriptArgs } from '../src/storage/event-request.js';
import { createTestRedis, createTestWorld, newRunId } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  expectRefusal,
  logOf,
  startSignal,
  storageTestWorld,
} from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const world = storageTestWorld('events-log');
const redis = createTestRedis();
const create = createOf(world);

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const waitCreated = (correlationId: string, resumeAt = new Date()) =>
  event('wait_created', {
    correlationId,
    specVersion: SPEC9,
    eventData: { resumeAt },
  });

const stepCreated = (correlationId: string, input = new Uint8Array([1])) =>
  event('step_created', {
    correlationId,
    specVersion: SPEC9,
    eventData: { stepName: 'add', input },
  });

const id = (prefix: string) => `${prefix}_${ulid()}`;

describe('event log: slots', () => {
  it('stays dense under 50 concurrent out-of-band writers', async () => {
    const runId = await createRun(world, { started: false });
    const { ready, go } = startSignal();
    const writers = Array.from({ length: 50 }, async (_, i) => {
      await ready;
      return create(runId, stepCreated(`step_${i}`));
    });
    go();
    const results = await Promise.all(writers);
    const slots = results.map((r) => eventIdToSlot(r.event!.eventId)!);
    expect(new Set(slots).size).toBe(50);
    const log = await logOf(world, runId);
    expect(log.slots).toEqual(Array.from({ length: 51 }, (_, i) => i + 1));
    expect(log.snapshot).toEqual({
      seq: 51,
      seqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
    });
  });

  it('a refused in-band write leaves seq, seqInBand and every entity unchanged', async () => {
    const runId = await createRun(world);
    const stepId = id('step');
    await create(runId, stepCreated(stepId), {
      inBand: true,
      expectedSeqInBand: 2,
    });
    const error = await expectRefusal(
      world,
      redis,
      () =>
        create(
          runId,
          event('step_started', {
            correlationId: stepId,
            specVersion: SPEC9,
            eventData: { attempt: 1 },
          }),
          { inBand: true, expectedSeqInBand: 2 }
        ),
      'InBandSupersededError',
      { status: 412, seq: 3, seqInBand: 3 }
    );
    expect(InBandSupersededError.is(error)).toBe(true);
    expect((await world.steps.get(runId, stepId)).status).toBe('pending');
    expect((await logOf(world, runId)).snapshot).toEqual({
      seq: 3,
      seqInBand: 3,
    });
  });

  it('refuses an in-band write with a malformed expected count before any read', async () => {
    const runId = await createRun(world);
    for (const expectedSeqInBand of [-1, 1.5, Number.NaN]) {
      await expectRefusal(
        world,
        redis,
        () =>
          create(runId, waitCreated(id('wait')), {
            inBand: true,
            expectedSeqInBand,
          }),
        'WorkflowWorldError',
        { status: 400 }
      );
    }
  });

  it('reports the events a stale writer skipped over (bump and report)', async () => {
    const runId = await createRun(world, { started: false });
    // The writer has seen slot 1 only; three other writes land first.
    for (let i = 0; i < 3; i++) await create(runId, stepCreated(id('step')));
    const result = await create(runId, waitCreated(id('wait')), {
      eventCount: 1,
    });
    expect(eventIdToSlot(result.event!.eventId)).toBe(5);
    expect(result.events?.map((e) => eventIdToSlot(e.eventId))).toEqual([
      2, 3, 4,
    ]);
    expect(result.cursor).toBeNull();
    expect(result.hasMore).toBe(false);
    // A writer whose count is current gets no report.
    const current = await create(runId, waitCreated(id('wait')), {
      eventCount: 5,
    });
    expect(current.events).toBeUndefined();
    expect(current.cursor).toBeUndefined();
    expect(current.hasMore).toBeUndefined();
  });

  it('returns the delta after sinceCursor, including the event just written, over the skipped report', async () => {
    const runId = await createRun(world, { started: false });
    const second = await create(runId, stepCreated(id('step')));
    await create(runId, stepCreated(id('step')));
    const result = await create(runId, waitCreated(id('wait')), {
      sinceCursor: second.event!.eventId,
      eventCount: 1,
    });
    expect(result.events?.map((e) => eventIdToSlot(e.eventId))).toEqual([3, 4]);
    expect(result.events?.at(-1)).toEqual(result.event);
    expect(result.cursor).toBe(result.event!.eventId);
    expect(result.hasMore).toBe(false);
  });

  it('returns from create exactly the event list and get return for its slot', async () => {
    const runId = newRunId();
    const results = [
      await create(
        runId,
        event('run_created', {
          specVersion: SPEC9,
          eventData: {
            deploymentId: 'dpl_test',
            workflowName: 'wf',
            input: new Uint8Array([1, 2, 3]),
            executionContext: { traceId: 't' },
          },
        })
      ),
      await create(runId, event('run_started', { specVersion: SPEC9 }), {
        inBand: true,
        expectedSeqInBand: 1,
        occurredAt: new Date(Date.now() - 1234),
      }),
      await create(runId, stepCreated(id('step'), new Uint8Array([9, 8])), {
        inBand: true,
        expectedSeqInBand: 2,
      }),
      await create(
        runId,
        waitCreated(id('wait'), new Date(1_700_000_000_123)),
        {
          inBand: true,
          expectedSeqInBand: 3,
        }
      ),
      await create(
        runId,
        event('hook_created', {
          correlationId: id('hook'),
          specVersion: SPEC9,
          eventData: { token: `tok-${ulid()}`, metadata: new Uint8Array([4]) },
        })
      ),
    ];
    const listed = (await world.events.list({ runId })).data;
    expect(listed).toHaveLength(results.length);
    for (const [i, result] of results.entries()) {
      expect(result.event).toEqual(listed[i]);
      expect(await world.events.get(runId, listed[i]!.eventId)).toEqual(
        listed[i]
      );
    }
  });

  it('stores and returns large payloads byte for byte (sent once, never echoed)', async () => {
    const big = (n: number, seed: number) =>
      Uint8Array.from({ length: n }, (_, i) => (i * 31 + seed) % 256);
    const runId = newRunId();
    const stepId = id('step');
    const lazyId = id('step');
    const hookId = id('hook');
    const runCreated = {
      deploymentId: 'dpl_test',
      workflowName: 'wf',
      input: big(300, 1),
      executionContext: { traceId: 't', blob: big(120, 2) },
    };
    const writes = [
      event('run_created', { specVersion: SPEC9, eventData: runCreated }),
      event('run_started', { specVersion: SPEC9 }),
      stepCreated(stepId, big(100_000, 3)),
      event('step_started', { correlationId: stepId, specVersion: SPEC9 }),
      event('step_completed', {
        correlationId: stepId,
        specVersion: SPEC9,
        eventData: { result: big(70_000, 4) },
      }),
      event('step_started', {
        correlationId: lazyId,
        specVersion: SPEC9,
        eventData: { stepName: 'lazy', input: big(500, 5) },
      }),
      event('hook_created', {
        correlationId: hookId,
        specVersion: SPEC9,
        eventData: { token: `tok-${ulid()}`, metadata: big(200, 6) },
      }),
    ];
    const results = [];
    for (const request of writes) results.push(await create(runId, request));
    expect(results[6]!.hook).toEqual(await world.hooks.get(hookId));
    results.push(
      await create(
        runId,
        event('run_completed', {
          specVersion: SPEC9,
          eventData: { output: big(400, 7) },
        })
      )
    );
    const listed = (await world.events.list({ runId })).data;
    expect(listed).toHaveLength(results.length);
    for (const [i, result] of results.entries()) {
      expect(result.event).toEqual(listed[i]);
    }
    expect(results[2]!.step?.input).toEqual(big(100_000, 3));
    expect(results[4]!.step).toEqual(await world.steps.get(runId, stepId));
    expect(results[5]!.step).toEqual(await world.steps.get(runId, lazyId));
    expect(results[7]!.run).toEqual(await world.runs.get(runId));
    expect(results[0]!.run?.input).toEqual(runCreated.input);
    const output = results[4]!.step!.output as Uint8Array;
    expect(Buffer.isBuffer(output)).toBe(false);
    expect(output).toEqual(big(70_000, 4));
  });

  it('sends a payload its eventData holds once, as parts the script joins', () => {
    const result = Uint8Array.from({ length: 4096 }, (_, i) => i % 251);
    const args = createScriptArgs({
      runId: newRunId(),
      minted: false,
      data: event('step_completed', {
        correlationId: id('step'),
        specVersion: SPEC9,
        eventData: { result },
      }),
      params: undefined,
      nowMs: Date.now(),
    });
    const sent = args.blobs.reduce((n, b) => n + b.length, 0);
    expect(sent).toBeLessThan(2 * result.length);
    const joins = args.request.joins as string[][];
    expect(joins.map((j) => j[0])).toEqual(['eventData']);
    const byName = new Map(
      args.request.blobs.map((name, i) => [name, args.blobs[i]!])
    );
    const joined = Buffer.concat(
      joins[0]!.slice(1).map((name) => byName.get(name)!)
    );
    expect(joined.equals(encode({ result }))).toBe(true);
    // The joined blob is echo index blobs + 1.
    expect(
      Buffer.from(args.echo[args.blobs.length]!).equals(encode({ result }))
    ).toBe(true);
  });

  it('round-trips payload bytes as plain Uint8Array, never Buffer', async () => {
    const input = new Uint8Array([0, 1, 2, 255]);
    const runId = await createRun(world, { input });
    const stepId = id('step');
    const created = await create(runId, stepCreated(stepId, input));
    const isPlain = (value: unknown) => {
      expect(value).toBeInstanceOf(Uint8Array);
      expect(Buffer.isBuffer(value)).toBe(false);
      expect([...(value as Uint8Array)]).toEqual([...input]);
    };
    isPlain((created.event!.eventData as { input: unknown }).input);
    isPlain(created.step?.input);
    isPlain((await world.runs.get(runId)).input);
    isPlain((await world.steps.get(runId, stepId)).input);
    const listed = (await world.events.list({ runId })).data;
    isPlain((listed[0]!.eventData as { input: unknown }).input);
    isPlain((listed[2]!.eventData as { input: unknown }).input);
  });

  it('keeps a millisecond createdAt and dates in eventData unchanged', async () => {
    const runId = await createRun(world);
    const occurredAt = new Date(1_765_000_000_987);
    const resumeAt = new Date(1_765_000_123_456);
    const written = await create(runId, waitCreated(id('wait'), resumeAt), {
      inBand: true,
      expectedSeqInBand: 2,
      occurredAt,
    });
    const [stored] = (
      await world.events.list({
        runId,
        pagination: { sortOrder: 'desc', limit: 1 },
      })
    ).data;
    for (const e of [written.event, stored]) {
      expect(e?.createdAt).toEqual(occurredAt);
      expect((e!.eventData as { resumeAt: Date }).resumeAt).toEqual(resumeAt);
    }
  });

  it('stamps an out-of-band write with the World clock, ignoring occurredAt', async () => {
    const runId = await createRun(world);
    const before = Date.now();
    const written = await create(runId, waitCreated(id('wait')), {
      occurredAt: new Date(0),
    });
    expect(written.event!.createdAt.getTime()).toBeGreaterThanOrEqual(before);
  });
});

describe('event log: reads', () => {
  it('pages ascending and descending with an exclusive event-id cursor and a snapshot on every page', async () => {
    const runId = await createRun(world, { started: false });
    for (let i = 0; i < 6; i++) await create(runId, stepCreated(id('step')));
    const snapshot = { seq: 7, seqInBand: 1 };

    const first = await world.events.list({
      runId,
      pagination: { limit: 3 },
    });
    expect(first.data.map((e) => eventIdToSlot(e.eventId))).toEqual([1, 2, 3]);
    expect(first).toMatchObject({
      cursor: slotToEventId(3),
      hasMore: true,
      snapshot,
    });
    const rest = await world.events.list({
      runId,
      pagination: { limit: 10, cursor: first.cursor! },
    });
    expect(rest.data.map((e) => eventIdToSlot(e.eventId))).toEqual([
      4, 5, 6, 7,
    ]);
    expect(rest).toMatchObject({ hasMore: false, snapshot });

    const desc = await world.events.list({
      runId,
      pagination: { sortOrder: 'desc', limit: 4 },
    });
    expect(desc.data.map((e) => eventIdToSlot(e.eventId))).toEqual([
      7, 6, 5, 4,
    ]);
    expect(desc.hasMore).toBe(true);
    const descRest = await world.events.list({
      runId,
      pagination: { sortOrder: 'desc', cursor: desc.cursor! },
    });
    expect(descRest.data.map((e) => eventIdToSlot(e.eventId))).toEqual([
      3, 2, 1,
    ]);
    expect(descRest.hasMore).toBe(false);

    // No limit: the whole log.
    expect((await world.events.list({ runId })).data).toHaveLength(7);
  });

  it("trims payloads only for resolveData 'none', keeping the bookkeeping fields", async () => {
    const runId = await createRun(world, { started: false });
    const stepId = id('step');
    await create(
      runId,
      event('step_created', {
        correlationId: stepId,
        specVersion: SPEC9,
        eventData: {
          stepName: 'add',
          input: new Uint8Array([1]),
          inline: false,
          creatorMessageId: 'msg_1',
        },
      })
    );
    const none = (await world.events.list({ runId, resolveData: 'none' }))
      .data[1];
    expect(none?.eventData).toEqual({
      stepName: 'add',
      inline: false,
      creatorMessageId: 'msg_1',
    });
    for (const resolveData of ['all', 'skip-step-inputs'] as const) {
      const full = (await world.events.list({ runId, resolveData })).data[1];
      expect(
        (full!.eventData as { input?: unknown }).input,
        resolveData
      ).toBeInstanceOf(Uint8Array);
    }
  });

  it('lists a correlation id run-scoped, ascending by default, and descending with limit 1', async () => {
    const runId = await createRun(world);
    const stepId = id('step');
    await create(runId, stepCreated(stepId));
    await create(runId, waitCreated(id('wait')));
    await create(
      runId,
      event('step_started', {
        correlationId: stepId,
        specVersion: SPEC9,
        eventData: { attempt: 1 },
      })
    );
    await create(
      runId,
      event('step_completed', {
        correlationId: stepId,
        specVersion: SPEC9,
        eventData: { stepName: 'add', result: new Uint8Array([7]) },
      })
    );
    const all = await world.events.listByCorrelationId({
      runId,
      correlationId: stepId,
    });
    expect(all.data.map((e) => e.eventType)).toEqual([
      'step_created',
      'step_started',
      'step_completed',
    ]);
    expect(all.hasMore).toBe(false);
    const last = await world.events.listByCorrelationId({
      runId,
      correlationId: stepId,
      resolveData: 'none',
      pagination: { sortOrder: 'desc', limit: 1 },
    });
    expect(last.data.map((e) => e.eventType)).toEqual(['step_completed']);
    expect(last.data[0]?.eventData).toEqual({ stepName: 'add' });
    expect(last.hasMore).toBe(true);
    const next = await world.events.listByCorrelationId({
      runId,
      correlationId: stepId,
      pagination: { sortOrder: 'desc', cursor: last.cursor! },
    });
    expect(next.data.map((e) => e.eventType)).toEqual([
      'step_started',
      'step_created',
    ]);
    // Another run's events under the same correlation id are not listed.
    const other = await createRun(world);
    expect(
      (
        await world.events.listByCorrelationId({
          runId: other,
          correlationId: stepId,
        })
      ).data
    ).toEqual([]);
  });

  it('answers a run with no log with an empty page and the creation counts', async () => {
    const page = await world.events.list({ runId: newRunId() });
    expect(page).toMatchObject({
      data: [],
      cursor: null,
      hasMore: false,
      snapshot: { seq: 0, seqInBand: IN_BAND_SEQ_AT_RUN_CREATION },
    });
    await expect(
      world.events.get(newRunId(), slotToEventId(1))
    ).rejects.toMatchObject({ name: 'WorkflowWorldError' });
  });
});

describe('run creation and start', () => {
  it('mints a wrun_ id for a null or empty run id and stores run_created at slot 1', async () => {
    for (const given of [null, '']) {
      const result = await create(
        given,
        event('run_created', {
          specVersion: SPEC9,
          eventData: {
            deploymentId: 'dpl_test',
            workflowName: 'wf',
            input: new Uint8Array([1]),
          },
        })
      );
      expect(result.run?.runId).toMatch(/^wrun_[0-9A-Z]{26}$/);
      expect(result.event?.eventId).toBe(slotToEventId(1));
      expect(result.run).toMatchObject({ status: 'pending', specVersion: 9 });
    }
  });

  it('refuses a client run id whose ULID time is out of range, writing nothing', async () => {
    await expectRefusal(
      world,
      redis,
      () =>
        create(
          'wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV',
          event('run_created', {
            eventData: {
              deploymentId: 'd',
              workflowName: 'wf',
              input: new Uint8Array([1]),
            },
          })
        ),
      'WorkflowWorldError',
      { status: 400 }
    );
  });

  it('refuses a second run_created and keeps the first event (EntityConflictError)', async () => {
    const runId = await createRun(world, { started: false });
    const error = await expectRefusal(
      world,
      redis,
      () =>
        create(
          runId,
          event('run_created', {
            eventData: {
              deploymentId: 'd',
              workflowName: 'other',
              input: new Uint8Array([2]),
            },
          })
        ),
      'EntityConflictError'
    );
    expect(EntityConflictError.is(error)).toBe(true);
    expect((await world.runs.get(runId)).workflowName).toBe('wf');
  });

  it('strips dynamicWorkflowCode from the stored run_created', async () => {
    const result = await create(
      newRunId(),
      event('run_created', {
        specVersion: SPEC9,
        eventData: {
          deploymentId: 'd',
          workflowName: 'wf',
          input: new Uint8Array([1]),
          dynamicWorkflowCode: new Uint8Array([5]),
        },
      })
    );
    expect(result.event?.eventData).not.toHaveProperty('dynamicWorkflowCode');
  });

  it('starts a pending run once; a second run_started appends nothing and preloads the log', async () => {
    const runId = await createRun(world, { started: false });
    const first = await create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      {
        inBand: true,
        expectedSeqInBand: 1,
      }
    );
    expect(first.run?.status).toBe('running');
    expect(first.run?.startedAt).toBeInstanceOf(Date);
    expect(first.allocated).toBe(1);
    expect(first.events?.map((e) => e.eventType)).toEqual([
      'run_created',
      'run_started',
    ]);
    expect(first.maxEvents).toBeGreaterThan(0);

    const again = await create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      { inBand: true, expectedSeqInBand: 2 }
    );
    expect(again.event).toBeUndefined();
    expect(again.allocated).toBe(0);
    expect(again.run?.status).toBe('running');
    expect(again.events).toHaveLength(2);
    expect((await logOf(world, runId)).snapshot).toEqual({
      seq: 2,
      seqInBand: 2,
    });

    const skipped = await create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      { skipPreload: true }
    );
    expect(skipped.events).toBeUndefined();
    expect(skipped.run?.status).toBe('running');
  });

  it('refuses run_started on a finished run (RunExpiredError) and on a missing one (WorkflowRunNotFoundError)', async () => {
    const runId = await createRun(world);
    await create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    const expired = await expectRefusal(
      world,
      redis,
      () => create(runId, event('run_started', { specVersion: SPEC9 })),
      'RunExpiredError',
      { status: 410, runId, runStatus: 'completed' }
    );
    expect(RunExpiredError.is(expired)).toBe(true);
    const missing = newRunId();
    const notFound = await expectRefusal(
      world,
      redis,
      () => create(missing, event('run_started', { specVersion: SPEC9 })),
      'WorkflowRunNotFoundError'
    );
    expect(WorkflowRunNotFoundError.is(notFound)).toBe(true);
  });

  it('resilient start: creates a missing run as run_created at slot 1 and run_started at slot 2', async () => {
    const runId = newRunId();
    const result = await create(
      runId,
      event('run_started', {
        specVersion: SPEC9,
        eventData: {
          deploymentId: 'dpl_test',
          workflowName: 'resilient',
          input: new Uint8Array([3]),
          attributes: { team: 'a' },
        },
      }),
      { inBand: true, expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION }
    );
    expect(result.run).toMatchObject({
      status: 'running',
      workflowName: 'resilient',
      attributes: { team: 'a' },
    });
    expect(result.allocated).toBe(1);
    const log = await logOf(world, runId);
    expect(log.types).toEqual(['run_created', 'run_started']);
    expect(log.snapshot).toEqual({ seq: 2, seqInBand: 2 });
    expect(log.events[0]?.eventData).toMatchObject({
      deploymentId: 'dpl_test',
      workflowName: 'resilient',
      input: new Uint8Array([3]),
    });
    expect(log.events[1]).not.toHaveProperty('eventData');
  });

  it('a run_created racing a resilient run_started creates the run once', async () => {
    for (let round = 0; round < 10; round++) {
      const runId = newRunId();
      const eventData = {
        deploymentId: 'dpl_test',
        workflowName: 'race',
        input: new Uint8Array([1]),
      };
      const { ready, go } = startSignal();
      const outcomes = Promise.allSettled([
        ready.then(() =>
          create(runId, event('run_created', { specVersion: SPEC9, eventData }))
        ),
        ready.then(() =>
          create(runId, event('run_started', { specVersion: SPEC9, eventData }))
        ),
      ]);
      go();
      const [created, started] = await outcomes;
      expect(started.status).toBe('fulfilled');
      const log = await logOf(world, runId);
      if (created.status === 'fulfilled') {
        expect(log.types).toEqual(['run_created', 'run_started']);
      } else {
        expect(EntityConflictError.is(created.reason)).toBe(true);
        expect(log.types).toEqual(['run_created', 'run_started']);
      }
      expect(log.slots).toEqual([1, 2]);
    }
  });
});

describe('spec version', () => {
  const pinned = async (value: string) => {
    const previous = process.env.WORKFLOW_SPEC_VERSION;
    process.env.WORKFLOW_SPEC_VERSION = value;
    try {
      const pinnedWorld = createTestWorld();
      const specVersion = pinnedWorld.specVersion;
      await pinnedWorld.close();
      return specVersion;
    } finally {
      if (previous === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
      else process.env.WORKFLOW_SPEC_VERSION = previous;
    }
  };

  it('declares the in-band fence', () => {
    expect(world.capabilities?.inBandFence).toBe(true);
  });

  it('reports 9 with WORKFLOW_SPEC_VERSION=9 and 8 with =8', async () => {
    expect(await pinned('9')).toBe(9);
    expect(await pinned('8')).toBe(8);
    expect(SPEC_VERSION_CURRENT).toBe(8);
  });
});
