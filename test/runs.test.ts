import { WorkflowRunNotFoundError } from '@workflow/errors';
import {
  encodeSnapshotEnvelope,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import { ulid } from 'ulid';
import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
import { RUN_STATUS_POLL_INTERVAL_MS } from '../src/storage/runs.js';
import { createTestRedis, newRunId } from './helpers.js';
import {
  createOf,
  createRun,
  event,
  keyPrefixOf,
  storageTestWorld,
} from './storage-helpers.js';

const SPEC9 = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const world = storageTestWorld('runs');
const redis = createTestRedis();
const create = createOf(world);
const keys = createKeys(keyPrefixOf(world));

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const bytes = (...values: number[]) => new Uint8Array(values);
const finish = (
  runId: string,
  eventType: 'run_completed' | 'run_failed' | 'run_cancelled',
  eventData: Record<string, unknown> = {}
) => create(runId, event(eventType, { specVersion: SPEC9, eventData }));

describe('runs.get and runs.getMany', () => {
  it('reads a run, trimming payloads only for resolveData none', async () => {
    const runId = await createRun(world, {
      input: bytes(1, 2),
      executionContext: { traceId: 'abc' },
    });
    const run = await world.runs.get(runId);
    expect(run).toMatchObject({
      runId,
      status: 'running',
      deploymentId: 'dpl_test',
      workflowName: 'wf',
      specVersion: SPEC9,
      input: bytes(1, 2),
      executionContext: { traceId: 'abc' },
      attributes: {},
    });
    for (const field of ['createdAt', 'updatedAt', 'startedAt'] as const) {
      expect(run[field]).toBeInstanceOf(Date);
    }
    const trimmed = await world.runs.get(runId, { resolveData: 'none' });
    expect(trimmed.input).toBeUndefined();
    expect(trimmed.executionContext).toEqual({ traceId: 'abc' });
  });

  it('refuses an unknown run with WorkflowRunNotFoundError', async () => {
    await expect(world.runs.get(newRunId())).rejects.toSatisfy(
      WorkflowRunNotFoundError.is
    );
  });

  it('getMany answers in request order with null for a missing run', async () => {
    const a = await createRun(world);
    const b = await createRun(world, { started: false });
    const missing = newRunId();
    const runs = await world.runs.getMany!([b, missing, a]);
    expect(runs.map((r) => r?.runId ?? null)).toEqual([b, null, a]);
    expect(runs[0]?.status).toBe('pending');
    expect(await world.runs.getMany!([])).toEqual([]);
  });
});

describe('runs.list', () => {
  // A World of its own, so the lists hold only this block's runs.
  const listWorld = storageTestWorld('runs-list');
  afterAll(() => listWorld.close());
  const listCreate = createOf(listWorld);

  it('filters by workflow name and status, newest first by default, paged by run id', async () => {
    const alpha: string[] = [];
    for (let i = 0; i < 4; i++) {
      alpha.push(await createRun(listWorld, { workflowName: 'alpha' }));
    }
    // Lists order by run id: two ids minted in one millisecond need not
    // sort in creation order.
    alpha.sort();
    const beta = await createRun(listWorld, {
      workflowName: 'beta',
      started: false,
    });
    await listCreate(
      alpha[1]!,
      event('run_completed', { specVersion: SPEC9, eventData: {} })
    );
    const ids = (page: { data: { runId: string }[] }) =>
      page.data.map((r) => r.runId);

    const all = await listWorld.runs.list();
    expect(ids(all)).toEqual([beta, ...alpha].sort().reverse());
    expect(all.hasMore).toBe(false);

    const byName = await listWorld.runs.list({ workflowName: 'alpha' });
    expect(ids(byName)).toEqual([...alpha].reverse());

    const running = await listWorld.runs.list({ status: 'running' });
    expect(ids(running)).toEqual(
      [alpha[0], alpha[2], alpha[3]].map(String).reverse()
    );
    const pendingOrDone = await listWorld.runs.list({
      status: ['pending', 'completed'],
    });
    expect(ids(pendingOrDone)).toEqual(
      [beta, alpha[1]].map(String).sort().reverse()
    );
    const nameAndStatus = await listWorld.runs.list({
      workflowName: 'alpha',
      status: 'completed',
    });
    expect(ids(nameAndStatus)).toEqual([alpha[1]]);
    expect((await listWorld.runs.list({ status: [] })).data).toEqual([]);

    const first = await listWorld.runs.list({
      workflowName: 'alpha',
      pagination: { limit: 3, sortOrder: 'asc' },
    });
    expect(ids(first)).toEqual(alpha.slice(0, 3));
    expect(first.hasMore).toBe(true);
    expect(first.cursor).toBe(alpha[2]);
    const rest = await listWorld.runs.list({
      workflowName: 'alpha',
      pagination: { limit: 3, sortOrder: 'asc', cursor: first.cursor! },
    });
    expect(ids(rest)).toEqual(alpha.slice(3));
    expect(rest.hasMore).toBe(false);

    const trimmed = await listWorld.runs.list({ resolveData: 'none' });
    expect(trimmed.data.every((r) => r.input === undefined)).toBe(true);
  });
});

describe('runs.list across status indexes', () => {
  const pagedWorld = storageTestWorld('runs-list-paged');
  afterAll(() => pagedWorld.close());
  const pagedCreate = createOf(pagedWorld);

  it('pages several statuses, and a name with statuses, by run id in both orders', async () => {
    const ids: string[] = [];
    const statusOf = new Map<string, string>();
    for (let i = 0; i < 12; i++) {
      const name = i % 2 === 0 ? 'even' : 'odd';
      const started = i % 3 !== 0;
      const runId = await createRun(pagedWorld, {
        workflowName: name,
        started,
      });
      let status = started ? 'running' : 'pending';
      if (i % 4 === 1) {
        await pagedCreate(
          runId,
          event('run_completed', { specVersion: SPEC9, eventData: {} })
        );
        status = 'completed';
      }
      ids.push(runId);
      statusOf.set(runId, status);
    }
    const pageAll = async (params: Record<string, unknown>) => {
      const seen: string[] = [];
      let cursor: string | undefined;
      for (;;) {
        const page = await pagedWorld.runs.list({
          ...params,
          resolveData: 'none',
          pagination: {
            ...(params.pagination as object),
            limit: 2,
            cursor,
          },
        } as never);
        seen.push(...page.data.map((r) => r.runId));
        expect(page.data.length).toBeLessThanOrEqual(2);
        if (!page.hasMore) return seen;
        expect(page.data).toHaveLength(2);
        cursor = page.cursor ?? undefined;
      }
    };
    for (const sortOrder of ['asc', 'desc'] as const) {
      // Run ids minted in one millisecond are not in creation order.
      const sorted = [...ids].sort();
      const ordered = sortOrder === 'asc' ? sorted : sorted.reverse();
      expect(
        await pageAll({
          status: ['pending', 'running'],
          pagination: { sortOrder },
        })
      ).toEqual(ordered.filter((r) => statusOf.get(r) !== 'completed'));
      expect(
        await pageAll({
          status: ['completed', 'pending'],
          workflowName: 'odd',
          pagination: { sortOrder },
        })
      ).toEqual(
        ordered.filter(
          (r, _) => ids.indexOf(r) % 2 === 1 && statusOf.get(r) !== 'running'
        )
      );
      expect(
        await pageAll({
          status: 'running',
          workflowName: 'even',
          pagination: { sortOrder },
        })
      ).toEqual(
        ordered.filter(
          (r) => ids.indexOf(r) % 2 === 0 && statusOf.get(r) === 'running'
        )
      );
    }
  });

  it('reads no payload for resolveData none', async () => {
    const runId = await createRun(pagedWorld, {
      input: new Uint8Array(64).fill(3),
    });
    const full = await pagedWorld.runs.get(runId);
    const trimmed = await pagedWorld.runs.get(runId, { resolveData: 'none' });
    expect(trimmed).toEqual({ ...full, input: undefined, output: undefined });
    const [many] = await pagedWorld.runs.getMany!([runId], {
      resolveData: 'none',
    });
    expect(many).toEqual(trimmed);
    const listed = await pagedWorld.runs.list({
      resolveData: 'none',
      pagination: { limit: 1 },
    });
    expect(listed.data[0]).toEqual(trimmed);
  });
});

describe('runs.waitForTerminalStatus (port of world-postgres run-status-wait)', () => {
  const wait = (runId: string, params: Record<string, unknown>) =>
    world.runs.waitForTerminalStatus!(runId, params);

  /** Resolves once the World listens for the run's terminal signal. */
  async function listening(runId: string) {
    await expect
      .poll(async () => {
        const [, count] = (await redis.pubsub(
          'NUMSUB',
          keys.wakeRunChannel(runId)
        )) as [string, number];
        return Number(count);
      })
      .toBeGreaterThan(0);
  }

  it('returns an already-terminal run immediately', async () => {
    const runId = await createRun(world);
    await finish(runId, 'run_completed', { output: bytes(2) });
    const startedAt = Date.now();
    const run = await wait(runId, { timeoutMs: 30_000 });
    expect(run.status).toBe('completed');
    expect(Date.now() - startedAt).toBeLessThan(RUN_STATUS_POLL_INTERVAL_MS);
  });

  it('is woken by the run-status signal, well before its reread', async () => {
    for (const [eventType, status] of [
      ['run_completed', 'completed'],
      ['run_failed', 'failed'],
      ['run_cancelled', 'cancelled'],
    ] as const) {
      const runId = await createRun(world);
      const pending = wait(runId, { timeoutMs: 30_000 });
      await listening(runId);
      const finishedAt = Date.now();
      await finish(runId, eventType, { error: { message: 'x' } });
      const run = await pending;
      expect(run.status).toBe(status);
      expect(Date.now() - finishedAt).toBeLessThan(
        RUN_STATUS_POLL_INTERVAL_MS / 2
      );
    }
  });

  it('notices a change made without a signal on its reread', async () => {
    const runId = await createRun(world);
    const pending = wait(runId, { timeoutMs: 30_000 });
    await listening(runId);
    // Not through the World, so nothing is published.
    await redis.hset(keys.run(runId), 'status', 'completed');
    const startedAt = Date.now();
    expect((await pending).status).toBe('completed');
    expect(Date.now() - startedAt).toBeLessThan(
      RUN_STATUS_POLL_INTERVAL_MS + 500
    );
  });

  it('returns the latest non-terminal run when the budget runs out', async () => {
    const runId = await createRun(world);
    const startedAt = Date.now();
    const run = await wait(runId, { timeoutMs: 200 });
    expect(run.status).toBe('running');
    expect(Date.now() - startedAt).toBeGreaterThanOrEqual(190);
    // No timeout: one read.
    expect((await wait(runId, {})).status).toBe('running');
  });

  it('stops early when the caller aborts', async () => {
    const runId = await createRun(world);
    const controller = new AbortController();
    const pending = wait(runId, {
      timeoutMs: 30_000,
      signal: controller.signal,
    });
    await listening(runId);
    const abortedAt = Date.now();
    controller.abort();
    expect((await pending).status).toBe('running');
    expect(Date.now() - abortedAt).toBeLessThan(RUN_STATUS_POLL_INTERVAL_MS);
  });

  it('fails like get for an unknown run', async () => {
    await expect(
      wait('wrun_01JB0000000000000000000000', { timeoutMs: 30_000 })
    ).rejects.toBeInstanceOf(WorkflowRunNotFoundError);
  });
});

describe('steps.get and steps.list', () => {
  it('lists a run’s steps by step id, newest first by default, with resolveData', async () => {
    const runId = await createRun(world);
    const stepIds = Array.from({ length: 5 }, () => `step_${ulid()}`).sort();
    for (const stepId of stepIds) {
      await create(
        runId,
        event('step_created', {
          correlationId: stepId,
          specVersion: SPEC9,
          eventData: { stepName: 'add', input: bytes(1) },
        })
      );
    }
    const ids = (page: { data: { stepId: string }[] }) =>
      page.data.map((s) => s.stepId);
    const first = await world.steps.list({
      runId,
      pagination: { limit: 2 },
    });
    expect(ids(first)).toEqual(stepIds.slice(3).reverse());
    expect(first.hasMore).toBe(true);
    const rest = await world.steps.list({
      runId,
      pagination: { cursor: first.cursor! },
    });
    expect(ids(rest)).toEqual(stepIds.slice(0, 3).reverse());
    expect(rest.hasMore).toBe(false);
    const asc = await world.steps.list({
      runId,
      pagination: { sortOrder: 'asc' },
      resolveData: 'none',
    });
    expect(ids(asc)).toEqual(stepIds);
    expect(asc.data.every((s) => s.input === undefined)).toBe(true);
    expect(
      (await world.steps.get(runId, stepIds[0]!, { resolveData: 'none' })).input
    ).toBeUndefined();
  });

  it('refuses an unknown step', async () => {
    const runId = await createRun(world);
    await expect(world.steps.get(runId, 'step_missing')).rejects.toMatchObject({
      name: 'WorkflowWorldError',
      message: 'Step not found: step_missing',
    });
  });
});

describe('experimental_snapshots', () => {
  const snapshots = world.experimental_snapshots!;
  const metadata = {
    eventsCursor: 'evnt_00000000000000000000000004',
    createdAt: new Date(1_765_000_000_123),
    eventCount: 4,
    formatVersion: 4,
  };

  it('saves, replaces, loads and deletes one snapshot per run', async () => {
    const runId = newRunId();
    expect(await snapshots.load(runId)).toBeNull();
    await snapshots.save(runId, bytes(1, 2, 3), metadata);
    const replaced = {
      ...metadata,
      eventsCursor: 'evnt_00000000000000000000000006',
    };
    await snapshots.save(runId, bytes(9), replaced);
    const loaded = await snapshots.load(runId);
    expect(loaded?.metadata).toEqual(replaced);
    expect(loaded?.data).toBeInstanceOf(Uint8Array);
    expect(Buffer.isBuffer(loaded?.data)).toBe(false);
    expect([...(loaded?.data ?? [])]).toEqual([9]);
    await snapshots.delete(runId);
    expect(await snapshots.load(runId)).toBeNull();
    await snapshots.delete(runId);
  });

  it('treats a blob that does not decode as a miss', async () => {
    const runId = newRunId();
    await redis.set(keys.snapshot(runId), Buffer.from('not an envelope'));
    expect(await snapshots.load(runId)).toBeNull();
    const envelope = encodeSnapshotEnvelope(metadata, bytes(1));
    await redis.set(
      keys.snapshot(runId),
      Buffer.from(envelope.subarray(0, envelope.length - 4))
    );
    expect(await snapshots.load(runId)).toBeNull();
  });
});
