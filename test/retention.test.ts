/**
 * Zero retention (`$retention: '0'`, plan 012): a finished run's payloads
 * are unreadable from the step that finishes it, late writes cannot bring
 * them back, and bounded maintenance then removes every stored copy. Every
 * World here skips its workers, so cleanup runs only when a test calls
 * `runMaintenance`: the reads between prove redaction with cleanup paused.
 */
import {
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import type { Redis } from 'ioredis';
import { ulid } from 'ulid';
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest';
import type { RedisWorld } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import { userStreamName } from '../src/streamer.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import { createOf, event } from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const QUEUE = '__wkf_workflow_retention' as never;
const encoder = new TextEncoder();
const redis: Redis = createTestRedis();
const open: RedisWorld[] = [];

afterEach(async () => {
  await Promise.all(open.splice(0).map((world) => world.close()));
});
afterAll(async () => {
  await redis.quit();
});

/** A World with its workers (and so its maintenance) off. */
function paused(prefix = uniquePrefix('retention')) {
  const world = createTestWorld({ keyPrefix: prefix, skipWorkers: true });
  open.push(world);
  return { world, prefix, keys: createKeys(prefix), create: createOf(world) };
}

/** A unique marker, and helpers to embed it in each payload kind. */
function sentinel(label: string) {
  const text = `SENTINEL-${label}-${ulid()}`;
  const bytes = encoder.encode(text);
  return { text, bytes, base64: Buffer.from(bytes).toString('base64') };
}

/** Keys under the prefix whose stored bytes hold a sentinel (raw or base64). */
async function leaks(prefix: string, marks: ReturnType<typeof sentinel>[]) {
  const needles = marks.flatMap((m) => [
    Buffer.from(m.text),
    Buffer.from(m.base64),
  ]);
  const found: string[] = [];
  let cursor = '0';
  do {
    const [next, keys] = await redis.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      500
    );
    cursor = next;
    for (const key of keys) {
      const type = await redis.type(key);
      let values: Buffer[] = [];
      if (type === 'string')
        values = [(await redis.getBuffer(key)) ?? Buffer.alloc(0)];
      else if (type === 'hash') values = await redis.hvalsBuffer(key);
      else if (type === 'list') values = await redis.lrangeBuffer(key, 0, -1);
      else if (type === 'set') values = await redis.smembersBuffer(key);
      else if (type === 'zset') values = await redis.zrangeBuffer(key, 0, -1);
      if (values.some((v) => needles.some((n) => v.includes(n))))
        found.push(key);
    }
  } while (cursor !== '0');
  return found;
}

async function drain(world: RedisWorld) {
  for (let turn = 0; turn < 50; turn++) {
    if ((await world.runMaintenance()).status === 'idle') return;
  }
  throw new Error('maintenance did not settle');
}

const runCreated = (
  input: Uint8Array,
  extra: Record<string, unknown> = {},
  /** `null`: no `$retention` attribute at all. */
  retention: string | null = '0'
) =>
  event('run_created', {
    specVersion: SPEC9,
    eventData: {
      deploymentId: 'dpl_test',
      workflowName: 'wf',
      input,
      ...(retention !== null && {
        attributes: { $retention: retention },
        allowReservedAttributes: true,
      }),
      ...extra,
    },
  });

const started = {
  inBand: true,
  expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
};
const stepEvent = (type: string, correlationId: string, eventData?: object) =>
  event(type, { correlationId, specVersion: SPEC9, eventData });

/** A started zero-retention run, holding a sentinel in every payload kind. */
async function populated(
  t: ReturnType<typeof paused>,
  retention: string | null = '0'
) {
  const marks = {
    input: sentinel('input'),
    context: sentinel('context'),
    step: sentinel('step-in'),
    stepOut: sentinel('step-out'),
    hook: sentinel('hook'),
    received: sentinel('received'),
    stream: sentinel('stream'),
    snapshot: sentinel('snapshot'),
    code: sentinel('dynamic-code'),
    message: sentinel('message'),
  };
  const runId = newRunId();
  await t.create(
    runId,
    runCreated(
      marks.input.bytes,
      {
        executionContext: { note: marks.context.text },
        dynamicWorkflowCode: marks.code.bytes,
      },
      retention
    )
  );
  await t.create(runId, event('run_started', { specVersion: SPEC9 }), started);
  const stepId = `step_${ulid()}`;
  await t.create(
    runId,
    stepEvent('step_created', stepId, {
      stepName: 's',
      input: marks.step.bytes,
    })
  );
  await t.create(runId, stepEvent('step_started', stepId));
  await t.create(
    runId,
    stepEvent('step_completed', stepId, { result: marks.stepOut.bytes })
  );
  const hookId = `hook_${ulid()}`;
  const token = `tok-${ulid()}`;
  await t.create(
    runId,
    stepEvent('hook_created', hookId, {
      token,
      metadata: { note: marks.hook.text },
      tokenRetentionUntil: new Date(Date.now() + 60_000),
    })
  );
  await t.create(
    runId,
    stepEvent('hook_received', hookId, { payload: marks.received.bytes })
  );
  await t.world.streams.write(runId, userStreamName(runId), marks.stream.bytes);
  await t.world.experimental_snapshots!.save(runId, marks.snapshot.bytes, {
    eventsCursor: 'evnt_00000000000000000000000004',
    createdAt: new Date(),
    eventCount: 4,
    formatVersion: 4,
  });
  await t.world.queue(QUEUE, {
    runId,
    runInput: {
      input: marks.message.bytes,
      deploymentId: 'dpl_test',
      workflowName: 'wf',
      specVersion: SPEC9,
    },
  } as never);
  return { runId, stepId, hookId, token, marks: Object.values(marks) };
}

/** What the SDK surface returns for the run: nothing may hold a sentinel. */
async function readable(
  t: ReturnType<typeof paused>,
  runId: string,
  token: string
) {
  const { world } = t;
  const chunks = await world.streams.getChunks(runId, userStreamName(runId));
  const snapshot = await world.experimental_snapshots!.load(runId);
  return {
    run: await world.runs.get(runId),
    many: await world.runs.getMany!([runId]),
    checked: await world.checkedStreams.getChunks(runId),
    runNoData: await world.runs.get(runId, { resolveData: 'none' }),
    listed: await world.runs.list({ resolveData: 'all' } as never),
    events: await world.events.list({ runId, resolveData: 'all' } as never),
    steps: await world.steps.list({ runId, resolveData: 'all' } as never),
    hook: await world.hooks.getByToken(token),
    hooks: await world.hooks.list({ runId, resolveData: 'all' } as never),
    chunks: chunks.data.map((c) => Buffer.from(c.data).toString()),
    info: await world.streams.getInfo(runId, userStreamName(runId)),
    snapshot: snapshot && Buffer.from(snapshot.data).toString(),
  };
}

function containsAny(value: unknown, marks: ReturnType<typeof sentinel>[]) {
  const seen = new WeakSet<object>();
  const text = JSON.stringify(value, (_k, v) => {
    if (v instanceof Uint8Array) return Buffer.from(v).toString();
    if (v && typeof v === 'object') {
      if (seen.has(v)) return undefined;
      seen.add(v);
    }
    return v;
  });
  return marks
    .filter((m) => text.includes(m.text) || text.includes(m.base64))
    .map((m) => m.text);
}

describe('zero retention', () => {
  for (const [ending, data] of [
    ['run_completed', { output: sentinel('output').bytes }],
    ['run_failed', { error: { message: sentinel('error').text } }],
    ['run_cancelled', undefined],
  ] as const) {
    it(`${ending}: payloads are unreadable at once and gone after cleanup`, async () => {
      const t = paused();
      const { runId, token, marks } = await populated(t);
      const ended = await t.create(
        runId,
        event(ending, { specVersion: SPEC9, eventData: data })
      );
      // The SDK result of the finishing write itself carries no payload.
      expect(containsAny(ended, marks)).toEqual([]);
      if (data) {
        const own = Object.values(data)[0];
        const mark =
          typeof own === 'object' && 'message' in own
            ? own.message
            : Buffer.from(own as Uint8Array).toString();
        expect(JSON.stringify(ended)).not.toContain(mark);
      }
      const before = await readable(t, runId, token);
      expect(before.run.expiredAt).toBeInstanceOf(Date);
      expect(before.run.status).toBe(ending.slice('run_'.length));
      expect(before.run.input).toBeUndefined();
      expect(before.run.output).toBeUndefined();
      expect(before.run.error).toBeUndefined();
      expect(before.chunks).toEqual([]);
      expect(before.info.done).toBe(true);
      expect(before.snapshot).toBeNull();
      expect(containsAny(before, marks)).toEqual([]);
      // Metadata stays: the hook still names its token, the log its types.
      expect(before.hook.token).toBe(token);
      expect(before.events.data.map((e) => e.eventType)).toContain(
        'hook_received'
      );

      // Raw copies remain until cleanup runs…
      expect((await leaks(t.prefix, marks)).length).toBeGreaterThan(0);
      await drain(t.world);
      // …and none after it.
      expect(await leaks(t.prefix, marks)).toEqual([]);
      expect(containsAny(await readable(t, runId, token), marks)).toEqual([]);
    });
  }

  it('the resilient start (run_started creating the run) persists the policy too', async () => {
    const t = paused();
    const runId = newRunId();
    const input = sentinel('resilient');
    const result = await t.create(
      runId,
      event('run_started', {
        specVersion: SPEC9,
        eventData: {
          deploymentId: 'dpl_test',
          workflowName: 'wf',
          input: input.bytes,
          attributes: { $retention: '0' },
          allowReservedAttributes: true,
        },
      }),
      started
    );
    expect(result.run?.status).toBe('running');
    expect(result.events?.map((e) => e.eventType)).toEqual([
      'run_created',
      'run_started',
    ]);
    expect(await redis.hget(t.keys.run(runId), 'retention')).toBe('0');
    await t.create(
      runId,
      event('run_completed', {
        specVersion: SPEC9,
        eventData: { output: input.bytes },
      })
    );
    expect((await t.world.runs.get(runId)).expiredAt).toBeInstanceOf(Date);
    await drain(t.world);
    expect(await leaks(t.prefix, [input])).toEqual([]);
  });

  it('keeps the start decision and resume identity without returning either payload', async () => {
    const t = paused();
    const runId = newRunId();
    const token = `tok-${ulid()}`;
    const mark = sentinel('start');
    const creation = runCreated(mark.bytes, {
      startHook: {
        token,
        metadata: { note: mark.text },
        tokenRetentionUntil: new Date(Date.now() + 60000),
      },
    });
    await t.create(runId, creation);
    const hook = await t.world.hooks.getByToken(token);
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    const receive = () =>
      t.create(
        runId,
        stepEvent('hook_received', hook.hookId, { token, payload: mark.bytes }),
        { resumeId: 'res_start' }
      );
    const original = await receive();
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    for (const cleanup of [false, true]) {
      if (cleanup) await drain(t.world);
      const replay = await t.create(runId, creation);
      const again = await receive();
      expect(replay.run?.expiredAt).toBeInstanceOf(Date);
      expect(again.event?.eventId).toBe(original.event?.eventId);
      const retained = await t.world.hooks.getByToken(token);
      expect(retained.hookId).toBe(hook.hookId);
      expect(containsAny([replay, again, retained], [mark])).toEqual([]);
    }
    expect(await leaks(t.prefix, [mark])).toEqual([]);
  });

  it('late step outcomes after the run ended stay redacted', async () => {
    const t = paused();
    const runId = newRunId();
    const late = sentinel('late');
    await t.create(runId, runCreated(sentinel('in').bytes));
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    const ids = [`step_${ulid()}`, `step_${ulid()}`];
    for (const stepId of ids) {
      await t.create(
        runId,
        stepEvent('step_created', stepId, { stepName: 's', input: late.bytes })
      );
      await t.create(runId, stepEvent('step_started', stepId));
    }
    await t.create(runId, event('run_cancelled', { specVersion: SPEC9 }));
    // The SDK may still report outcomes of steps that were running.
    const outcomes = [
      stepEvent('step_completed', ids[0], { result: late.bytes }),
      stepEvent('step_failed', ids[1], { error: { message: late.text } }),
    ];
    for (const data of outcomes) {
      const result = await t.create(runId, data);
      expect(result.event?.eventType).toBe(data.eventType);
      expect(containsAny(result, [late])).toEqual([]);
    }
    const steps = await t.world.steps.list({
      runId,
      resolveData: 'all',
    } as never);
    expect(containsAny(steps, [late])).toEqual([]);
    const events = await t.world.events.list({
      runId,
      resolveData: 'all',
    } as never);
    expect(containsAny(events, [late])).toEqual([]);
    await drain(t.world);
    expect(await leaks(t.prefix, [late])).toEqual([]);
  });

  it('late writes cannot recreate payloads: streams, snapshots and queued resends', async () => {
    const t = paused();
    const runId = newRunId();
    const late = sentinel('resurrect');
    await t.create(runId, runCreated(sentinel('in').bytes));
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    await t.world.streams.write(runId, userStreamName(runId), late.bytes);
    await t.world.experimental_snapshots!.save(runId, late.bytes, {
      eventsCursor: 'evnt_00000000000000000000000004',
      createdAt: new Date(),
      eventCount: 4,
      formatVersion: 4,
    });
    await t.world.queue(QUEUE, {
      runId,
      runInput: {
        input: late.bytes,
        deploymentId: 'dpl_test',
        workflowName: 'wf',
        specVersion: SPEC9,
      },
    } as never);
    expect(await t.world.experimental_snapshots!.load(runId)).toBeNull();
    const chunks = await t.world.streams.getChunks(
      runId,
      userStreamName(runId)
    );
    expect(chunks.data).toEqual([]);
    expect(await leaks(t.prefix, [late])).toEqual([]);
  });

  it('redacts an event reply if the run finishes during its preload', async () => {
    const t = paused();
    const runId = newRunId();
    const mark = sentinel('preload');
    await t.create(runId, runCreated(mark.bytes));
    const client = redis.duplicate({ autoResendUnfulfilledCommands: false });
    const reader = createTestWorld({
      redis: client,
      keyPrefix: t.prefix,
      skipWorkers: true,
    });
    try {
      const get = client.hget.bind(client);
      const preload = vi
        .spyOn(client, 'hget')
        .mockImplementationOnce(async (key, field) => {
          await t.create(
            runId,
            event('run_completed', { specVersion: SPEC9, eventData: {} })
          );
          return get(key, field);
        });
      const reply = await createOf(reader)(
        runId,
        event('run_started', { specVersion: SPEC9 }),
        started
      );
      expect(preload).toHaveBeenCalledWith(t.keys.run(runId), 'seq');
      expect(containsAny(reply, [mark])).toEqual([]);
      expect(reply.run?.expiredAt).toBeInstanceOf(Date);
    } finally {
      await reader.close();
      client.disconnect();
    }
  });

  it('stops open raw and checked readers at the next pull after expiry', async () => {
    const t = paused();
    const { runId } = await populated(t);
    const name = userStreamName(runId);
    await t.world.streams.writeMulti!(runId, name, ['two', 'three']);
    const readers = [
      (await t.world.streams.get(runId, name)).getReader(),
      (await t.world.checkedStreams.get(runId)).getReader(),
    ];
    for (const reader of readers)
      expect((await reader.read()).done).toBe(false);
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    for (const reader of readers)
      expect(await reader.read()).toEqual({ done: true, value: undefined });
  });

  it('holds no unread chunk of a stream written before its zero-retention run was created', async () => {
    const t = paused();
    const runId = newRunId();
    const name = userStreamName(runId);
    // Written before `run_created`: the run's retention is not known yet.
    await t.world.streams.writeMulti!(runId, name, ['one', 'two', 'three']);
    const readers = [
      (await t.world.streams.get(runId, name)).getReader(),
      (await t.world.checkedStreams.get(runId)).getReader(),
    ];
    for (const reader of readers)
      expect((await reader.read()).done).toBe(false);
    await t.create(runId, runCreated(sentinel('input').bytes));
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    for (const reader of readers)
      expect(await reader.read()).toEqual({ done: true, value: undefined });
  });

  it('a queued message of the run is never delivered after it expired', async () => {
    const t = paused();
    const { runId, marks } = await populated(t);
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    // The claim path deletes it (and maintenance would too): count stored messages.
    const messages = await redis.zcard(t.keys.runMessages(runId));
    expect(messages).toBeGreaterThan(0);
    await drain(t.world);
    expect(await redis.zcard(t.keys.runMessages(runId))).toBe(0);
    expect(await leaks(t.prefix, marks)).toEqual([]);
  });

  it('a retained hook still excludes another claimant while its metadata is unreadable', async () => {
    const t = paused();
    const { runId, token, hookId, marks } = await populated(t);
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    await drain(t.world);
    const hook = await t.world.hooks.getByToken(token);
    expect(hook.hookId).toBe(hookId);
    expect(hook).not.toHaveProperty('metadata', expect.anything());
    const claimant = newRunId();
    await t.create(claimant, runCreated(sentinel('c').bytes, {}, null));
    await t.create(
      claimant,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    const conflict = await t.create(
      claimant,
      stepEvent('hook_created', `hook_${ulid()}`, { token })
    );
    expect(conflict.event).toMatchObject({
      eventType: 'hook_conflict',
      eventData: { conflictingRunId: runId },
    });
    // A forced claim takes it over without carrying the old metadata along.
    const forced = await t.create(
      claimant,
      stepEvent('hook_created', `hook_${ulid()}`, { token, force: true })
    );
    expect(containsAny(forced, marks)).toEqual([]);
    expect(await leaks(t.prefix, marks)).toEqual([]);
  });

  it('paginated reads stay redacted beyond one page', async () => {
    const t = paused();
    const runId = newRunId();
    const mark = sentinel('page');
    await t.create(runId, runCreated(mark.bytes));
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    for (let i = 0; i < 30; i++) {
      await t.create(
        runId,
        stepEvent('step_created', `step_${ulid()}`, {
          stepName: 's',
          input: mark.bytes,
        })
      );
    }
    await t.create(runId, event('run_cancelled', { specVersion: SPEC9 }));
    let cursor: string | null | undefined;
    let pages = 0;
    do {
      const page = await t.world.events.list({
        runId,
        resolveData: 'all',
        pagination: { limit: 7, cursor: cursor ?? undefined },
      } as never);
      expect(containsAny(page, [mark])).toEqual([]);
      cursor = page.hasMore ? page.cursor : null;
      pages++;
    } while (cursor);
    expect(pages).toBeGreaterThan(1);
    const steps = await t.world.steps.list({
      runId,
      resolveData: 'all',
      pagination: { limit: 5 },
    } as never);
    expect(containsAny(steps, [mark])).toEqual([]);
    await drain(t.world);
    expect(await leaks(t.prefix, [mark])).toEqual([]);
  });

  it('refuses a $retention change that would reverse the policy', async () => {
    const t = paused();
    const runId = newRunId();
    await t.create(runId, runCreated(sentinel('x').bytes));
    await expect(
      t.world.runs.experimentalSetAttributes!(
        runId,
        [{ key: '$retention', value: '1d' }] as never,
        {
          allowReservedAttributes: true,
        } as never
      )
    ).rejects.toMatchObject({ status: 409 });
    expect(await redis.hget(t.keys.run(runId), 'retention')).toBe('0');
  });
});

describe('stream ownership for zero retention', () => {
  it('refuses admission when another run already wrote its default stream', async () => {
    const t = paused();
    const runId = newRunId();
    const other = sentinel('other');
    await t.world.streams.write(newRunId(), userStreamName(runId), other.bytes);
    await expect(
      t.create(runId, runCreated(sentinel('in').bytes))
    ).rejects.toMatchObject({
      status: 409,
    });
    // Nothing was created, and the other run's bytes are intact.
    expect(await redis.exists(t.keys.run(runId))).toBe(0);
    expect((await leaks(t.prefix, [other])).length).toBeGreaterThan(0);
  });

  it('a pre-creation writer of its own id is accepted and pinned; another run is refused after', async () => {
    const t = paused();
    const runId = newRunId();
    const own = sentinel('own');
    await t.world.streams.write(runId, userStreamName(runId), own.bytes);
    await t.create(runId, runCreated(sentinel('in').bytes));
    await expect(
      t.world.streams.write(
        newRunId(),
        userStreamName(runId),
        sentinel('intruder').bytes
      )
    ).rejects.toThrow();
    await t.create(
      runId,
      event('run_started', { specVersion: SPEC9 }),
      started
    );
    await t.create(
      runId,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    await drain(t.world);
    expect(await leaks(t.prefix, [own])).toEqual([]);
  });

  it('races admission against a conflicting pre-creation writer: refused, or owned with the writer refused', async () => {
    for (let round = 0; round < 8; round++) {
      const t = paused();
      const runId = newRunId();
      const intruder = sentinel('race');
      const [admission, write] = await Promise.allSettled([
        t.create(runId, runCreated(sentinel('in').bytes)),
        t.world.streams.write(
          newRunId(),
          userStreamName(runId),
          intruder.bytes
        ),
      ]);
      if (admission.status === 'fulfilled') {
        expect(write.status).toBe('rejected');
        expect(await leaks(t.prefix, [intruder])).toEqual([]);
      } else {
        expect(admission.reason).toMatchObject({ status: 409 });
        expect(await redis.exists(t.keys.run(runId))).toBe(0);
      }
    }
  });

  it('a zero-retention run cannot write a stream another run owns', async () => {
    const t = paused();
    const owner = newRunId();
    const name = userStreamName(owner);
    await t.world.streams.write(owner, name, sentinel('theirs').bytes);
    const runId = newRunId();
    await t.create(runId, runCreated(sentinel('in').bytes));
    await expect(
      t.world.streams.write(runId, name, sentinel('mine').bytes)
    ).rejects.toThrow();
  });
});

describe('controls: retention other than "0" keeps data', () => {
  for (const [label, retention] of [
    ['missing', null],
    ['nonzero', '1d'],
    ['unknown', 'forever'],
  ] as const) {
    it(`${label} $retention`, async () => {
      const t = paused();
      const { runId, token, marks } = await populated(t, retention);
      await t.create(
        runId,
        event('run_completed', { specVersion: SPEC9, eventData: {} })
      );
      await drain(t.world);
      const after = await readable(t, runId, token);
      expect(after.run.expiredAt).toBeUndefined();
      expect(Buffer.from(after.run.input as Uint8Array).toString()).toBe(
        marks[0].text
      );
      expect(after.chunks).toEqual([marks[6].text]);
      expect(await redis.hget(t.keys.run(runId), 'retention')).toBeNull();
    });
  }
});
