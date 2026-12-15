/**
 * Deliberate pruning: `runs.deleteDataMany` (the SDK contract, bounded and
 * resumable) and `scripts/prune.mjs` (dry run first, explicit apply). Every
 * World here skips its workers; maintenance runs only when called.
 */
import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import {
  DeleteRunsDataResultSchema,
  IN_BAND_SEQ_AT_RUN_CREATION,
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
} from 'vitest';
import type { RedisWorld } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_PARK,
} from '../src/lua/queue.js';
import { DELETE_DATA_SOURCE } from '../src/lua/retention.js';
import { evalScript, luaScript, unwrapReply } from '../src/redis.js';
import { userStreamName } from '../src/streamer.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import { createOf, event, stateOf } from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const QUEUE = '__wkf_workflow_pruning' as never;
const QUEUE_PREFIX = '__wkf_workflow_';
const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const PRUNE = path.join(ROOT, 'scripts', 'prune.mjs');
const DELETE_DATA = luaScript('retention.deleteData', ...DELETE_DATA_SOURCE);
const run = promisify(execFile);
const encoder = new TextEncoder();
const redis = createTestRedis();
const open: RedisWorld[] = [];

afterEach(async () => {
  await Promise.all(open.splice(0).map((world) => world.close()));
});
afterAll(async () => {
  await redis.quit();
});

function fixture(prefix = uniquePrefix('prune')) {
  const world = createTestWorld({ keyPrefix: prefix, skipWorkers: true });
  open.push(world);
  return { world, prefix, keys: createKeys(prefix), create: createOf(world) };
}
type Fixture = ReturnType<typeof fixture>;

// Single-request assertions model an upgraded, already indexed prefix.
// Other suites can leave many thousands of unrelated keys on this DB.
// The separate migration test below exercises the cold pass and retries.
async function indexedFixture() {
  const t = fixture();
  await redis.set(t.keys.purgeBackfill(), 'done');
  return t;
}

const marker = (label: string) => encoder.encode(`PRUNE-${label}-${ulid()}`);
const started = {
  inBand: true,
  expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
};

async function startRun(
  t: Fixture,
  options: { zero?: boolean; input?: Uint8Array } = {}
) {
  const runId = newRunId();
  await t.create(
    runId,
    event('run_created', {
      specVersion: SPEC9,
      eventData: {
        deploymentId: 'dpl_test',
        workflowName: 'wf',
        input: options.input ?? marker('input'),
        ...(options.zero && {
          attributes: { $retention: '0' },
          allowReservedAttributes: true,
        }),
      },
    })
  );
  await t.create(runId, event('run_started', { specVersion: SPEC9 }), started);
  return runId;
}

async function finish(t: Fixture, runId: string, output = marker('output')) {
  await t.create(
    runId,
    event('run_completed', { specVersion: SPEC9, eventData: { output } })
  );
}

async function finishedRun(t: Fixture, steps = 0) {
  const input = marker('input');
  const runId = await startRun(t, { input });
  for (let i = 0; i < steps; i++) {
    await t.create(
      runId,
      event('step_created', {
        correlationId: `step_${ulid()}`,
        specVersion: SPEC9,
        eventData: { stepName: 's', input },
      })
    );
  }
  await t.world.streams.write(runId, userStreamName(runId), input);
  await finish(t, runId, input);
  return { runId, input };
}

/** Whether any key under the prefix still holds these bytes. */
async function holds(prefix: string, bytes: Uint8Array) {
  const needle = Buffer.from(bytes);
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
      if (values.some((v) => v.includes(needle))) return true;
    }
  } while (cursor !== '0');
  return false;
}

async function drain(world: RedisWorld) {
  for (let turn = 0; turn < 100; turn++) {
    if ((await world.runMaintenance()).status === 'idle') return;
  }
  throw new Error('maintenance did not settle');
}

const outcomes = (result: { results: { outcome: string }[] }) =>
  result.results.map((r) => r.outcome);

describe('runs.deleteDataMany', () => {
  it('answers every outcome in request order, with totals the schema accepts', async () => {
    const t = await indexedFixture();
    const done = await finishedRun(t);
    const running = await startRun(t);
    const zero = await startRun(t, { zero: true });
    await finish(t, zero);
    // A candidate cancelled before its run was created (start hook fenced),
    // which wrote a stream under its id first.
    const fenced = newRunId();
    await redis.hset(t.keys.startHook(fenced), {
      decision: 'fenced',
      token: `tok-${ulid()}`,
    });
    const early = marker('pre-creation');
    await t.world.streams.write(fenced, userStreamName(fenced), early);
    // A run whose stream another run also wrote: ownership unproven.
    const shared = await finishedRun(t);
    await t.world.streams.write(
      newRunId(),
      userStreamName(shared.runId),
      marker('other')
    );

    const ids = [
      done.runId,
      running,
      newRunId(),
      'wrun_{bad}',
      zero,
      fenced,
      shared.runId,
    ];
    const result = DeleteRunsDataResultSchema.parse(
      await t.world.runs.deleteDataMany!({ runIds: ids })
    );
    expect(result.results.map((r) => r.runId)).toEqual(ids);
    expect(result.results).toEqual([
      { runId: done.runId, outcome: 'deleted' },
      {
        runId: running,
        outcome: 'skipped',
        reason: 'run_not_terminal',
        status: 'running',
      },
      { runId: ids[2], outcome: 'not_found' },
      { runId: ids[3], outcome: 'not_found' },
      { runId: zero, outcome: 'already_deleted' },
      { runId: fenced, outcome: 'not_created' },
      {
        runId: shared.runId,
        outcome: 'failed',
        code: 'stream_ownership_unproven',
        retryable: false,
      },
    ]);
    expect(result.summary).toEqual({
      requested: 7,
      deleted: 1,
      alreadyDeleted: 1,
      skipped: 1,
      notCreated: 1,
      notFound: 2,
      failed: 1,
    });
    // Deleted means gone, metadata kept.
    expect(await holds(t.prefix, done.input)).toBe(false);
    const run = await t.world.runs.get(done.runId);
    expect(run.status).toBe('completed');
    expect(run.expiredAt).toBeInstanceOf(Date);
    expect(run.input).toBeUndefined();
    expect(await holds(t.prefix, early)).toBe(false);
    // Refused before anything changed: the run's payloads are all still there.
    expect(await holds(t.prefix, shared.input)).toBe(true);
    expect((await t.world.runs.get(shared.runId)).expiredAt).toBeUndefined();
  });

  it('a repeat answers already_deleted; a run finishing after a skip is deleted next time', async () => {
    const t = await indexedFixture();
    const a = await finishedRun(t);
    const b = await startRun(t);
    const first = await t.world.runs.deleteDataMany!({ runIds: [a.runId, b] });
    expect(outcomes(first)).toEqual(['deleted', 'skipped']);
    await finish(t, b);
    const second = await t.world.runs.deleteDataMany!({ runIds: [a.runId, b] });
    expect(outcomes(second)).toEqual(['already_deleted', 'deleted']);
    const third = await t.world.runs.deleteDataMany!({ runIds: [b, a.runId] });
    expect(outcomes(third)).toEqual(['already_deleted', 'already_deleted']);
  });

  it('refuses malformed requests: none, more than 100, duplicates', async () => {
    const t = fixture();
    const ids = Array.from({ length: 101 }, () => newRunId());
    for (const runIds of [[], ids, [ids[0], ids[0]]]) {
      await expect(
        t.world.runs.deleteDataMany!({ runIds })
      ).rejects.toMatchObject({ status: 400 });
    }
  });

  it('bounded pages resume across calls and maintenance, and report deletion once', async () => {
    const t = fixture();
    const { runId, input } = await finishedRun(t, 230);
    const step = async (budget: number) =>
      unwrapReply(
        DELETE_DATA,
        await evalScript(
          redis,
          DELETE_DATA,
          [],
          [t.prefix, runId, Date.now(), budget]
        )
      ).map(String);
    // A tiny budget: the deletion stops part way, its progress stored.
    expect(await step(1)).toEqual(['more']);
    expect(await step(5)).toEqual(['more']);
    // Payloads are unreadable already (expiry came with the preflight's end).
    expect((await t.world.runs.get(runId)).input).toBeUndefined();
    expect(await holds(t.prefix, input)).toBe(true);
    // A restart: maintenance (any process) continues from the stored cursor.
    await drain(t.world);
    expect(await holds(t.prefix, input)).toBe(false);
    // The request that asked for it learns it is done, once.
    expect(
      outcomes(await t.world.runs.deleteDataMany!({ runIds: [runId] }))
    ).toEqual(['deleted']);
    expect(
      outcomes(await t.world.runs.deleteDataMany!({ runIds: [runId] }))
    ).toEqual(['already_deleted']);
  });

  it('concurrent reapers delete once and agree', async () => {
    const t = await indexedFixture();
    const other = createTestWorld({ keyPrefix: t.prefix, skipWorkers: true });
    open.push(other);
    const runs = await Promise.all(
      Array.from({ length: 4 }, () => finishedRun(t, 20))
    );
    const runIds = runs.map((r) => r.runId);
    const replies = await Promise.all([
      t.world.runs.deleteDataMany!({ runIds }),
      other.runs.deleteDataMany!({ runIds: [...runIds].reverse() }),
      t.world.runMaintenance(),
      other.runs.deleteDataMany!({ runIds }),
    ]);
    const all = replies.flatMap((r) => ('results' in r ? r.results : []));
    for (const runId of runIds) {
      const mine = all.filter((r) => r.runId === runId).map((r) => r.outcome);
      expect(mine.filter((o) => o === 'deleted')).toHaveLength(1);
      expect(
        mine.filter((o) => o !== 'deleted' && o !== 'already_deleted')
      ).toEqual([]);
    }
    for (const { input } of runs)
      expect(await holds(t.prefix, input)).toBe(false);
  });

  it('keeps a pruned candidate fenced after the start decision ages out', async () => {
    const t = await indexedFixture();
    const runId = newRunId();
    await redis.hset(t.keys.startHook(runId), 'decision', 'fenced');
    const remove = () => t.world.runs.deleteDataMany!({ runIds: [runId] });
    expect(outcomes(await remove())).toEqual(['not_created']);
    await redis.del(t.keys.startHook(runId));
    const input = marker('fenced');
    const data = { deploymentId: 'dpl_test', workflowName: 'wf', input };
    for (const type of ['run_created', 'run_started'] as const) {
      await expect(
        t.create(
          runId,
          event(type, { specVersion: SPEC9, eventData: data }),
          type === 'run_started' ? started : undefined
        )
      ).rejects.toMatchObject({ status: 409 });
    }
    expect(outcomes(await remove())).toEqual(['not_created']);
    expect(await redis.exists(t.keys.run(runId))).toBe(0);
    expect(await holds(t.prefix, input)).toBe(false);
  });

  it('inventories old delayed and parked messages and resume digests before reporting deletion', async () => {
    const t = fixture(uniquePrefix('upgrade[*]?'));
    const { runId, input } = await finishedRun(t);
    const send = () =>
      t.world.queue(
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
        { delaySeconds: 600 }
      );
    const { messageId: first } = await send();
    const { messageId: second } = await send();
    const delayed = String(first);
    const parked = String(second);
    // The earliest rows only identify their run in the body. Later rows
    // carry runId, but neither was registered under the run.
    await redis.hdel(t.keys.queueMessage(delayed), 'runId', 'dep');
    await redis.hset(t.keys.queueMessage(parked), 'state', 'parked');
    await redis.zrem(t.keys.queueDue(), parked);
    await redis.zadd(t.keys.queueParked(), 0, parked);
    await redis.del(t.keys.runMessages(runId));
    const resume = t.keys.resume(runId, 'res_legacy');
    await redis.hset(resume, 'digest', 'old-digest', 'slot', 2);
    const other = fixture(t.prefix.replace('[*]?', '*a'));
    const unrelated = other.keys.resume(runId, 'res_other');
    await redis.hset(unrelated, 'digest', 'keep');
    const remove = () => t.world.runs.deleteDataMany!({ runIds: [runId] });
    let result = await remove();
    if (result.results[0]?.outcome === 'failed') {
      expect(result.results[0]).toMatchObject({
        code: 'deletion_in_progress',
        retryable: true,
      });
      await drain(t.world);
      result = await remove();
    }
    expect(await redis.get(t.keys.purgeBackfill())).toBe('done');
    expect(outcomes(result)).toEqual(['deleted']);
    expect(
      await redis.exists(
        t.keys.queueMessage(parked),
        t.keys.queueMessage(delayed)
      )
    ).toBe(0);
    expect(await redis.zcard(t.keys.queueParked())).toBe(0);
    expect(await redis.zcard(t.keys.queueDue())).toBe(0);
    expect(await redis.hgetall(resume)).toEqual({ slot: '2' });
    expect(await redis.hget(unrelated, 'digest')).toBe('keep');
    expect(await redis.exists(other.keys.runResumes(runId))).toBe(0);
  });

  it('indexes a message of a writer not upgraded yet when it is claimed, so deleting its run removes it parked', async () => {
    // The one-time inventory already ran: only the claim can index the row.
    const t = await indexedFixture();
    const input = marker('input');
    const runId = await startRun(t, { input });
    const { messageId } = await t.world.queue(QUEUE, {
      runId,
      runInput: {
        input,
        deploymentId: 'dpl_test',
        workflowName: 'wf',
        specVersion: SPEC9,
      },
    } as never);
    const id = String(messageId);
    // As a process on the previous version wrote it: not under its run.
    await redis.del(t.keys.runMessages(runId));
    const claimed = unwrapReply(
      QUEUE_CLAIM,
      await evalScript(
        redis,
        QUEUE_CLAIM,
        [],
        [t.prefix, 1, 60000, 200, ulid(), '1']
      )
    );
    const [claimedId, lease] = (claimed[1] as unknown[]).map(String);
    expect(claimedId).toBe(id);
    expect(await redis.zscore(t.keys.runMessages(runId), id)).toBe('0');
    unwrapReply(
      QUEUE_PARK,
      await evalScript(
        redis,
        QUEUE_PARK,
        [],
        [
          t.prefix,
          id,
          lease!,
          'retry-budget',
          'boom',
          'failures',
          '0',
          '',
          0,
          0,
        ]
      )
    );
    expect(await redis.hget(t.keys.queueMessage(id), 'state')).toBe('parked');
    await finish(t, runId, input);
    const result = await t.world.runs.deleteDataMany!({ runIds: [runId] });
    expect(outcomes(result)).toEqual(['deleted']);
    expect(await redis.exists(t.keys.queueMessage(id))).toBe(0);
    expect(await redis.zcard(t.keys.queueParked())).toBe(0);
    expect(await holds(t.prefix, input)).toBe(false);
  });

  it.each(['renew', 'ack', 'claim'])(
    'blocks an expired delivery at %s without waking its gate',
    async (mode) => {
      const t = fixture();
      const runId = await startRun(t, { zero: true });
      const send = () =>
        t.world.queue(
          '__wkf_workflow_wf' as never,
          { runId, runSpecVersion: SPEC9 } as never
        );
      const { messageId } = await send();
      const id = String(messageId);
      const key = t.keys.queueMessage(id);
      const claim = async () =>
        unwrapReply(
          QUEUE_CLAIM,
          await evalScript(
            redis,
            QUEUE_CLAIM,
            [],
            [t.prefix, 10, 60000, 200, ulid(), '1']
          )
        );
      if (mode === 'claim') {
        await redis.hdel(key, 'dep', 'runId');
      } else {
        await claim();
        await send();
        await claim();
        expect(
          await redis.hget(t.keys.queueGate(QUEUE_PREFIX + runId), 'pending')
        ).toBe('1');
      }
      await finish(t, runId);
      if (mode === 'claim') {
        expect(await claim()).toHaveLength(1);
      } else {
        const lease = (await redis.hget(key, 'lease'))!;
        if (mode === 'renew') {
          expect(
            unwrapReply(
              QUEUE_EXTEND,
              await evalScript(
                redis,
                QUEUE_EXTEND,
                [],
                [t.prefix, 60000, id, lease]
              )
            )
          ).toEqual([lease]);
        } else {
          expect(
            unwrapReply(
              QUEUE_ACK,
              await evalScript(
                redis,
                QUEUE_ACK,
                [],
                [t.prefix, id, lease, '1', 10, 60000]
              )
            )
          ).toEqual(['acked']);
        }
      }
      expect(
        await redis.exists(key, t.keys.queueGate(QUEUE_PREFIX + runId))
      ).toBe(0);
      await drain(t.world);
      expect(await redis.zcard(t.keys.runMessages(runId))).toBe(0);
    }
  );

  it('waits for a live delivery, then deletes its message', async () => {
    const t = await indexedFixture();
    const { runId, input } = await finishedRun(t);
    // A message of the run, claimed (in flight) with a short lease.
    await t.world.queue(QUEUE, {
      runId,
      runInput: {
        input,
        deploymentId: 'dpl_test',
        workflowName: 'wf',
        specVersion: SPEC9,
      },
    } as never);
    const claimed = unwrapReply(
      QUEUE_CLAIM,
      await evalScript(
        redis,
        QUEUE_CLAIM,
        [],
        [t.prefix, 10, 600, 200, `lease-${ulid()}`, '0', QUEUE_PREFIX]
      )
    );
    expect(claimed.length).toBeGreaterThan(1);
    const waiting = await t.world.runs.deleteDataMany!({ runIds: [runId] });
    expect(waiting.results[0]).toEqual({
      runId,
      outcome: 'failed',
      code: 'deletion_in_progress',
      retryable: true,
    });
    // Unreadable already; physically kept only by the live delivery.
    expect((await t.world.runs.get(runId)).input).toBeUndefined();
    await new Promise((resolve) => setTimeout(resolve, 700));
    expect(
      outcomes(await t.world.runs.deleteDataMany!({ runIds: [runId] }))
    ).toEqual(['deleted']);
    expect(await holds(t.prefix, input)).toBe(false);
  });

  it('keeps unknown (legacy) streams intact and never reports them deleted', async () => {
    const t = fixture();
    const { runId, input } = await finishedRun(t);
    // A name written before ownership existed: chunks, no ownership record.
    const legacy = `strm_legacy_${ulid()}`;
    const bytes = marker('legacy');
    await redis.rpush(t.keys.streamChunks(legacy), Buffer.from(bytes));
    await redis.sadd(t.keys.runStreams(runId), legacy);
    const result = await t.world.runs.deleteDataMany!({ runIds: [runId] });
    expect(result.results[0]).toMatchObject({
      outcome: 'failed',
      retryable: false,
    });
    expect(await holds(t.prefix, bytes)).toBe(true);
    expect(await holds(t.prefix, input)).toBe(true);
  });

  it('a stream turning shared after expiry is kept and flagged unresolved', async () => {
    const t = fixture();
    const runId = await startRun(t, { zero: true });
    const bytes = marker('mine');
    await t.world.streams.write(runId, userStreamName(runId), bytes);
    await finish(t, runId);
    // An older World build writing to the name after the decision.
    await redis.hset(
      t.keys.streamMeta(userStreamName(runId)),
      'access',
      'shared'
    );
    await drain(t.world);
    expect(await redis.hget(t.keys.runPurge(runId), 'unresolved')).toBe('1');
    expect(await holds(t.prefix, bytes)).toBe(true);
    expect(
      (await t.world.runs.deleteDataMany!({ runIds: [runId] })).results[0]
    ).toMatchObject({
      outcome: 'failed',
      code: 'stream_ownership_unproven',
      retryable: false,
    });
    // Still unresolved on a repeat: the name is looked at again, and kept.
    const remove = () => t.world.runs.deleteDataMany!({ runIds: [runId] });
    expect((await remove()).results[0]).toMatchObject({ outcome: 'failed' });
    expect(await holds(t.prefix, bytes)).toBe(true);
    expect(await redis.hget(t.keys.runPurge(runId), 'unresolved')).toBe('1');
    // The operator attributes the name and removes it: the next request
    // finishes the deletion instead of failing for good.
    const name = userStreamName(runId);
    await redis.del(t.keys.streamMeta(name), t.keys.streamChunks(name));
    expect(outcomes(await remove())).toEqual(['already_deleted']);
    expect(
      await redis.hmget(t.keys.runPurge(runId), 'done', 'unresolved')
    ).toEqual(['1', null]);
    expect(await holds(t.prefix, bytes)).toBe(false);
  });

  it('answers a kept name once the second look finished, however many names the run has', async () => {
    const t = fixture();
    const runId = await startRun(t, { zero: true });
    const bytes = marker('mine');
    const name = userStreamName(runId);
    await t.world.streams.write(runId, name, bytes);
    await finish(t, runId);
    await redis.hset(t.keys.streamMeta(name), 'access', 'shared');
    // More registered names than one request examines (16 calls of 200).
    await redis.sadd(
      t.keys.runStreams(runId),
      ...Array.from({ length: 3400 }, (_, i) => `${name}_gone${i}`)
    );
    await drain(t.world);
    const remove = async () =>
      (await t.world.runs.deleteDataMany!({ runIds: [runId] })).results[0];
    for (let round = 0; round < 2; round++) {
      // The second look outlasts the request; maintenance finishes it.
      expect(await remove()).toMatchObject({
        outcome: 'failed',
        code: 'deletion_in_progress',
        retryable: true,
      });
      await drain(t.world);
      expect(await remove()).toMatchObject({
        outcome: 'failed',
        code: 'stream_ownership_unproven',
        retryable: false,
      });
    }
    expect(await holds(t.prefix, bytes)).toBe(true);
  });
});

describe('scripts/prune.mjs', () => {
  const env = () => ({
    ...process.env,
    WORKFLOW_REDIS_URL: inject('redisUrl'),
  });
  const prune = (...args: string[]) =>
    run(process.execPath, [PRUNE, ...args], { env: env(), cwd: ROOT }).then(
      ({ stdout }) => ({ code: 0, stdout, stderr: '' }),
      (error: { code: number; stdout: string; stderr: string }) => error
    );

  beforeAll(() => {
    if (!existsSync(path.join(ROOT, 'dist', 'storage', 'retention.js'))) {
      throw new Error('scripts/prune.mjs needs dist/: run `pnpm build` first');
    }
  });

  it('--help documents the options with examples on a disposable prefix', async () => {
    const { code, stdout } = await prune('--help');
    expect(code).toBe(0);
    for (const option of [
      '--prefix',
      '--url',
      '--before',
      '--limit',
      '--cursor',
      '--apply',
    ]) {
      expect(stdout).toContain(option);
    }
    const examples = stdout
      .slice(stdout.indexOf('Examples'))
      .split('\n')
      .filter((line) => line.includes('node scripts/prune.mjs --'));
    expect(examples.length).toBeGreaterThan(0);
    for (const line of examples)
      expect(line).toContain('--prefix prune-example');
  });

  it('refuses to run without an explicit prefix, or to apply without a cutoff', async () => {
    expect((await prune()).code).toBe(2);
    expect(
      (await prune('--before', '2026-01-01T00:00:00Z', '--apply')).code
    ).toBe(2);
    for (const date of ['2026-02-31', '2026-05-01T13:00:00', '1']) {
      expect(
        (
          await prune(
            '--prefix',
            uniquePrefix('prune'),
            '--apply',
            '--before',
            date
          )
        ).code
      ).toBe(2);
    }
    expect(
      (await prune('--prefix', ' wrong ', '--apply', '--before', '2026-01-01'))
        .code
    ).toBe(2);
    const missingCutoff = await prune(
      '--prefix',
      uniquePrefix('prune'),
      '--apply'
    );
    expect(missingCutoff.code).toBe(2);
    expect(missingCutoff.stderr).toContain('--before');
    expect((await prune('--prefix', 'x', '--before', 'yesterday')).code).toBe(
      2
    );
  });

  it('a dry run counts without writing; apply deletes; a repeat finds nothing left', async () => {
    const t = await indexedFixture();
    const finished = await Promise.all(
      Array.from({ length: 3 }, () => finishedRun(t))
    );
    const active = await startRun(t);
    // A run that asked for zero retention before this version: data kept.
    const legacy = await finishedRun(t);
    await redis.hset(
      t.keys.run(legacy.runId),
      'attributes',
      JSON.stringify({ $retention: '0' })
    );
    const cutoff = new Date(Date.now() + 1000).toISOString();

    const before = await stateOf(redis, t.prefix);
    const dry = await prune(
      '--prefix',
      t.prefix,
      '--before',
      cutoff,
      '--limit',
      '2'
    );
    expect(dry.code).toBe(0);
    const firstPage = JSON.parse(dry.stdout);
    expect(firstPage.mode).toBe('dry-run');
    expect(firstPage.counts.examined).toBe(2);
    expect(firstPage.nextCursor).toEqual(expect.any(String));
    const rest = JSON.parse(
      (
        await prune(
          '--prefix',
          t.prefix,
          '--before',
          cutoff,
          '--cursor',
          firstPage.nextCursor
        )
      ).stdout
    );
    expect(rest.nextCursor).toBeNull();
    expect(firstPage.counts.examined + rest.counts.examined).toBe(5);
    expect(firstPage.counts.selected + rest.counts.selected).toBe(4);
    expect(firstPage.counts.active + rest.counts.active).toBe(1);
    expect(
      firstPage.counts.legacyZeroRetention + rest.counts.legacyZeroRetention
    ).toBe(1);
    // Counts only: no payload bytes in the output.
    for (const { input } of [...finished, legacy]) {
      expect(dry.stdout).not.toContain(Buffer.from(input).toString());
    }
    expect(await stateOf(redis, t.prefix)).toEqual(before);

    const applied = await prune(
      '--prefix',
      t.prefix,
      '--before',
      cutoff,
      '--apply'
    );
    expect(applied.code).toBe(0);
    const report = JSON.parse(applied.stdout);
    expect(report.summary).toMatchObject({
      requested: 4,
      deleted: 4,
      failed: 0,
    });
    for (const { input } of [...finished, legacy]) {
      expect(await holds(t.prefix, input)).toBe(false);
    }
    expect((await t.world.runs.get(active)).input).toBeDefined();

    const repeat = JSON.parse(
      (await prune('--prefix', t.prefix, '--before', cutoff, '--apply')).stdout
    );
    expect(repeat.counts.selected).toBe(0);
    expect(repeat.summary.requested).toBe(0);
  });

  it('honours the cutoff: runs finished after it are left alone', async () => {
    const t = await indexedFixture();
    const old = await finishedRun(t);
    await redis.hset(
      t.keys.run(old.runId),
      'completedAt',
      String(Date.parse('2020-01-01'))
    );
    const recent = await finishedRun(t);
    const result = JSON.parse(
      (
        await prune(
          '--prefix',
          t.prefix,
          '--before',
          '2021-01-01T00:00:00Z',
          '--apply'
        )
      ).stdout
    );
    expect(result.summary).toMatchObject({ requested: 1, deleted: 1 });
    expect(await holds(t.prefix, old.input)).toBe(false);
    expect(await holds(t.prefix, recent.input)).toBe(true);
  });
});
