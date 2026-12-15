import { type ChildProcess, fork } from 'node:child_process';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  getQueueTopicPrefix,
  IN_BAND_SEQ_AT_RUN_CREATION,
  type QueuePrefix,
  type ValidQueueName,
} from '@workflow/world';
import type { Redis } from 'ioredis';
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
import { type RedisWorldOptions, resolveConfig } from '../src/config.js';
import type { RedisWorld } from '../src/index.js';
import { QUEUE_CLAIM, QUEUE_PARK } from '../src/lua/queue.js';
import { RECOVERY_PAGE_SIZE } from '../src/queue/recovery.js';
import { evalScript, unwrapReply } from '../src/redis.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import {
  createTestQueue,
  recordDeliveries,
  SPEC9,
  until,
} from './queue-helpers.js';
import { createOf, event, stateOf } from './storage-helpers.js';

const PREFIX = getQueueTopicPrefix('workflow', undefined) as QueuePrefix;
const QUEUE = `${PREFIX}wf` as ValidQueueName;
const FIXTURE = fileURLToPath(
  new URL('./fixtures/worker.mjs', import.meta.url)
);
const BUILT = fileURLToPath(new URL('../dist/index.js', import.meta.url));

const redis = createTestRedis();
const open: RedisWorld[] = [];
const children: ChildProcess[] = [];

afterEach(async () => {
  for (const child of children.splice(0)) {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
    }
  }
  await Promise.all(open.splice(0).map((world) => world.close()));
});

afterAll(async () => {
  await redis.quit();
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A World on the shared test prefix; recovery is explicit unless asked. */
function world(keyPrefix: string, options: RedisWorldOptions = {}) {
  const created = createTestWorld({
    keyPrefix,
    pollIntervalMs: 50,
    recoveryIntervalMs: 0,
    recoveryGraceMs: 0,
    ...options,
  });
  open.push(created);
  return created;
}

const strict = (deploymentId: string): RedisWorldOptions => ({
  deploymentId,
  deploymentRouting: 'strict',
});

/** Creates a run pinned to `deploymentId` and starts it in band. */
async function newRun(
  w: RedisWorld,
  deploymentId: string,
  options: {
    started?: boolean;
    executionContext?: Record<string, unknown>;
  } = {}
): Promise<string> {
  const create = createOf(w);
  const runId = newRunId();
  await create(
    runId,
    event('run_created', {
      specVersion: SPEC9,
      eventData: {
        deploymentId,
        workflowName: 'wf',
        input: new Uint8Array([1]),
        ...(options.executionContext && {
          executionContext: options.executionContext,
        }),
      },
    })
  );
  if (options.started !== false) {
    await create(runId, event('run_started', { specVersion: SPEC9 }), {
      inBand: true,
      expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
    });
  }
  return runId;
}

const newHook = async (w: RedisWorld, runId: string) => {
  const hookId = `hook_${ulid()}`;
  const token = `tok-${ulid()}`;
  await createOf(w)(
    runId,
    event('hook_created', { correlationId: hookId, eventData: { token } })
  );
  return { hookId, token };
};

/** A resume committed by a producer that never sends its wake. */
const resumeWithoutWake = (
  w: RedisWorld,
  runId: string,
  hook: { hookId: string; token: string }
) =>
  createOf(w)(
    runId,
    event('hook_received', {
      correlationId: hook.hookId,
      eventData: { token: hook.token, payload: new Uint8Array([2]) },
    })
  );

/** Every stored message of `runId`, wherever it is. */
async function messagesOf(
  keyPrefix: string,
  runId: string
): Promise<Record<string, string>[]> {
  const found: Record<string, string>[] = [];
  let cursor = '0';
  do {
    const [next, keys] = await redis.scan(
      cursor,
      'MATCH',
      `${keyPrefix}:q:msg:*`,
      'COUNT',
      1000
    );
    cursor = next;
    for (const key of keys) {
      const message = await redis.hgetall(key);
      if (message.runId === runId) found.push({ id: key, ...message });
    }
  } while (cursor !== '0');
  return found;
}

const generationsOf = (keyPrefix: string, runId: string) =>
  redis.hgetall(`${keyPrefix}:{${runId}}:orch`);

/** Records deliveries of an in-process handler that acknowledges. */
function record(
  w: RedisWorld,
  respond: (body: Record<string, unknown>) => Promise<unknown> | unknown = () =>
    undefined
) {
  const seen: Record<string, unknown>[] = [];
  w.registerHandler(
    PREFIX,
    w.createQueueHandler(PREFIX, async (message) => {
      const body = message as Record<string, unknown>;
      seen.push(body);
      return respond(body);
    })
  );
  return {
    seen,
    of: (runId: string) => seen.filter((body) => body.runId === runId),
  };
}

/** The key prefix's state without operation receipts (expiring bookkeeping). */
async function queueState(keyPrefix: string) {
  const state = await stateOf(redis as Redis, keyPrefix);
  for (const key of state.keys()) {
    if (key.startsWith(`${keyPrefix}:receipt:`)) state.delete(key);
  }
  return state;
}

describe('deployment routing', () => {
  it('defaults to shared routing: no affinity, every consumer takes every build', async () => {
    const keyPrefix = uniquePrefix('dep');
    const shared = world(keyPrefix);
    expect(shared.capabilities?.deploymentAffinity).toBeUndefined();
    expect(await shared.getDeploymentId()).toBe('redis');
    // A version-tagged id is synthetic: never an affinity guard.
    const tagged = world(keyPrefix, {
      deploymentId: 'dpl_local@5.9.0',
      skipWorkers: true,
    });
    expect(tagged.capabilities?.deploymentAffinity).toBeUndefined();

    const v1 = await newRun(shared, 'dpl_v1');
    const v2 = await newRun(shared, 'dpl_v2');
    const seen = record(shared);
    await shared.queue(QUEUE, { runId: v1, runSpecVersion: SPEC9 });
    await shared.queue(QUEUE, { runId: v2, runSpecVersion: SPEC9 });
    await shared.start();
    await until(
      () => seen.seen.length,
      (n) => n === 2
    );
  });

  it('accepts strict routing only for a deployment id that names one build', () => {
    const env = {};
    for (const deploymentId of [
      undefined,
      '',
      'redis',
      'latest',
      'dpl_local@5.9.0',
      'has:colon',
      'x'.repeat(129),
    ]) {
      expect(
        () => resolveConfig({ deploymentRouting: 'strict', deploymentId }, env),
        String(deploymentId)
      ).toThrow(/deploymentRouting 'strict'/);
    }
    expect(
      resolveConfig(
        { deploymentRouting: 'strict', deploymentId: 'dpl_v1' },
        env
      ).deploymentRouting
    ).toBe('strict');
    expect(
      resolveConfig(
        {},
        {
          WORKFLOW_REDIS_DEPLOYMENT_ROUTING: 'strict',
          WORKFLOW_REDIS_DEPLOYMENT_ID: 'dpl_v1',
        }
      )
    ).toMatchObject({ deploymentRouting: 'strict', deploymentId: 'dpl_v1' });
    expect(() =>
      resolveConfig({}, { WORKFLOW_REDIS_DEPLOYMENT_ROUTING: 'pinned' })
    ).toThrow(/Invalid deploymentRouting/);
    expect(() =>
      resolveConfig({}, { WORKFLOW_REDIS_RECOVERY_GRACE_MS: 'soon' })
    ).toThrow(/WORKFLOW_REDIS_RECOVERY_GRACE_MS/);
  });

  it('keeps build 1 jobs (orchestration, steps, late timers, resumes, re-routes) from build 2, and build 1 resumes them', async () => {
    const keyPrefix = uniquePrefix('dep');
    const v2 = world(keyPrefix, strict('dpl_v2'));
    expect(v2.capabilities?.deploymentAffinity).toBe(true);
    expect(await v2.getDeploymentId()).toBe('dpl_v2');
    const a = await newRun(v2, 'dpl_v1');
    const b = await newRun(v2, 'dpl_v2');
    const seen2 = record(v2);

    // Sent by build 2's runtime, as each of its paths sends them.
    const now = Date.now();
    await v2.queue(QUEUE, { runId: a, runSpecVersion: SPEC9 });
    await v2.queue(
      QUEUE,
      {
        runId: a,
        stepId: 'step_1',
        stepName: 'add',
        runSpecVersion: SPEC9,
        runContext: { deploymentId: 'dpl_v1', specVersion: SPEC9 },
      },
      { idempotencyKey: `step:${a}:step_1` }
    );
    await v2.queue(
      QUEUE,
      { runId: a, runSpecVersion: SPEC9 },
      { delaySeconds: 0.2, idempotencyKey: `wait:${a}:1` }
    );
    await v2.queue(QUEUE, {
      runId: a,
      runSpecVersion: SPEC9,
      hookResumeTiming: {
        resumeRequestedAtMs: now,
        queuePublishRequestedAtMs: now,
      },
    });
    // The affinity guard's re-route: explicitly targeted, delayed.
    await v2.queue(
      QUEUE,
      { runId: a, runSpecVersion: SPEC9, deploymentMismatchRetryCount: 1 },
      { deploymentId: 'dpl_v1', delaySeconds: 0.1 }
    );
    await v2.queue(QUEUE, { runId: b, runSpecVersion: SPEC9 });

    await v2.start();
    await until(
      () => seen2.of(b).length,
      (n) => n === 1
    );
    // Past every timer and several polls: still waiting for its build.
    await sleep(700);
    expect(seen2.of(a)).toEqual([]);
    const waiting = await messagesOf(keyPrefix, a);
    expect(waiting).toHaveLength(5);
    expect(waiting.every((m) => m.dep === 'dpl_v1' && m.state === 'due')).toBe(
      true
    );
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v1`)).toBe(5);
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v1:${PREFIX}`)).toBe(5);

    // Build 1 comes back: its jobs run there, without another send.
    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => messagesOf(keyPrefix, a),
      (left) => left.length === 0
    );
    expect(seen1.of(a).some((body) => body.stepId === 'step_1')).toBe(true);
    expect(seen1.of(a).filter((body) => !body.stepId).length).toBeGreaterThan(
      0
    );
    expect(seen1.of(b)).toEqual([]);
    expect(seen2.of(a)).toEqual([]);
  });

  it('applies deployment eligibility to an HTTP consumer', async () => {
    if (!existsSync(BUILT)) throw new Error('Run `pnpm build` first');
    const keyPrefix = uniquePrefix('dep');
    const producer = world(keyPrefix, { skipWorkers: true });
    const a = await newRun(producer, 'dpl_v1');
    const b = await newRun(producer, 'dpl_v2');
    const http = spawn(keyPrefix, 'ack', {
      // The runs' creation is recent: their own sends follow.
      WORKER_RECOVERY_GRACE_MS: '60000',
      WORKER_HTTP: '1',
      WORKER_DEPLOYMENT_ID: 'dpl_v2',
      WORKER_ROUTING: 'strict',
    });
    await http.next((r) => r.type === 'ready');
    await producer.queue(QUEUE, { runId: a, runSpecVersion: SPEC9 });
    await producer.queue(QUEUE, { runId: b, runSpecVersion: SPEC9 });
    await http.next((r) => r.type === 'answered');
    await sleep(500);
    expect(
      http.reports.filter((r) => r.type === 'entered').map((r) => r.runId)
    ).toEqual([b]);
    expect(await messagesOf(keyPrefix, a)).toHaveLength(1);

    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => seen1.of(a).length,
      (n) => n === 1
    );
  });

  it('routes legacy rows by their stored run, and leaves an ambiguous one to an isolated drain', async () => {
    const keyPrefix = uniquePrefix('dep');
    const producer = world(keyPrefix, { skipWorkers: true });
    const pinned = await newRun(producer, 'dpl_v1');
    // Created under the shared default id: no build can claim it as its own.
    const ambiguous = await newRun(producer, 'redis');
    const legacy = async (runId: string) => {
      const messageId = (
        await producer.queue(QUEUE, { runId, runSpecVersion: SPEC9 })
      ).messageId!;
      // As an older producer wrote it: no deployment, only the global index.
      await redis.hdel(`${keyPrefix}:q:msg:${messageId}`, 'dep');
      await redis.del(
        `${keyPrefix}:q:due:${PREFIX}`,
        `${keyPrefix}:q:dd:dpl_v1`,
        `${keyPrefix}:q:dd:dpl_v1:${PREFIX}`
      );
      return messageId;
    };
    await legacy(pinned);
    const old = await legacy(ambiguous);

    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => seen1.of(pinned).length,
      (n) => n === 1
    );
    await sleep(400);
    expect(seen1.of(ambiguous)).toEqual([]);
    expect(await redis.hget(`${keyPrefix}:q:msg:${old}`, 'dep')).toBe('redis');

    // A shared consumer, run apart from the strict builds, drains it.
    const drain = world(keyPrefix);
    const drained = record(drain);
    await drain.start();
    await until(
      () => drained.of(ambiguous).length,
      (n) => n === 1
    );
  });

  it('refuses a send that names another deployment than its run, or none, before writing', async () => {
    const keyPrefix = uniquePrefix('dep');
    const v2 = world(keyPrefix, { ...strict('dpl_v2'), skipWorkers: true });
    const a = await newRun(v2, 'dpl_v1');
    const before = await queueState(keyPrefix);

    await expect(
      v2.queue(
        QUEUE,
        { runId: a, runSpecVersion: SPEC9 },
        { deploymentId: 'dpl_v2' }
      )
    ).rejects.toMatchObject({ status: 400, code: 'deployment-conflict' });
    // A start whose two hints disagree, and one that names no build.
    const start = (deploymentId: string) => ({
      runId: newRunId(),
      runInput: {
        input: new Uint8Array([1]),
        deploymentId,
        workflowName: 'wf',
        specVersion: SPEC9,
      },
    });
    await expect(
      v2.queue(QUEUE, start('dpl_v1'), { deploymentId: 'dpl_v2' })
    ).rejects.toMatchObject({ status: 400, code: 'deployment-conflict' });
    await expect(v2.queue(QUEUE, start('latest'))).rejects.toMatchObject({
      status: 400,
      code: 'deployment-invalid',
    });
    expect(await queueState(keyPrefix)).toEqual(before);

    // A start before its run is routed by its own metadata.
    const early = start('dpl_v1');
    await v2.queue(QUEUE, early, { deploymentId: 'dpl_v1' });
    const [stored] = await messagesOf(keyPrefix, early.runId);
    expect(stored).toMatchObject({ dep: 'dpl_v1', start: '1' });
    // A message without a run goes to the sending build.
    const { messageId } = await v2.queue(
      `${PREFIX}health_check` as ValidQueueName,
      {
        __healthCheck: true,
        correlationId: 'c1',
      }
    );
    expect(await redis.hget(`${keyPrefix}:q:msg:${messageId}`, 'dep')).toBe(
      'dpl_v2'
    );
  });
});

describe('recovery', () => {
  it('three concurrent starts over 30 runs wake exactly the uncovered generations, once', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const covered: string[] = [];
    const uncovered: string[] = [];
    const finished: string[] = [];
    const legacy: string[] = [];
    const sleeping: string[] = [];
    for (let i = 0; i < 6; i++) {
      // Suspended on a hook, its last wake delivered and acknowledged.
      const runId = await newRun(setup, 'dpl_v1');
      await newHook(setup, runId);
      covered.push(runId);
      // Suspended on a far timer, armed by its last delivery.
      const asleep = await newRun(setup, 'dpl_v1');
      sleeping.push(asleep);
    }
    for (let i = 0; i < 8; i++) {
      const runId = await newRun(setup, 'dpl_v1');
      const hook = await newHook(setup, runId);
      uncovered.push(runId);
      // Some had a delivery; then a resume whose wake was never sent.
      if (i % 2 === 0) await resumeWithoutWake(setup, runId, hook);
    }
    for (let i = 0; i < 5; i++) {
      const runId = await newRun(setup, 'dpl_v1');
      await createOf(setup)(
        runId,
        event('run_completed', {
          specVersion: SPEC9,
          eventData: { output: new Uint8Array([1]) },
        })
      );
      finished.push(runId);
    }
    for (let i = 0; i < 5; i++) {
      const runId = await newRun(setup, 'dpl_v1');
      // Written before generations existed.
      await redis.del(`${keyPrefix}:{${runId}}:orch`);
      legacy.push(runId);
    }
    // Deliver the suspended runs' last wakes (they cover every write so
    // far), and arm the sleepers' timers: a bare queue, which never sweeps.
    const consumer = createTestQueue({ keyPrefix });
    const seen = recordDeliveries(consumer.queue, () => undefined, PREFIX);
    for (const runId of [...covered, ...sleeping]) {
      await consumer.queue.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    }
    for (const runId of sleeping) {
      await consumer.queue.queue(
        QUEUE,
        { runId, runSpecVersion: SPEC9 },
        { delaySeconds: 3600, idempotencyKey: `wait:${runId}` }
      );
    }
    await consumer.queue.start();
    await until(
      () => seen.deliveries.length,
      (n) => n === covered.length + sleeping.length
    );
    await consumer.close();
    const total = covered.length + sleeping.length + uncovered.length;
    expect(total + finished.length + legacy.length).toBe(30);

    // No delivery target anywhere: the wakes stay visible.
    const starters = [0, 1, 2].map(() => world(keyPrefix));
    await Promise.all(starters.map((s) => s.start()));
    expect(await redis.hget(`${keyPrefix}:q:recovery`, 'owner')).toBeNull();

    const counts = async (runs: string[]) =>
      Promise.all(
        runs.map(async (id) => (await messagesOf(keyPrefix, id)).length)
      );
    expect(await counts(covered)).toEqual(covered.map(() => 0));
    expect(await counts(sleeping)).toEqual(sleeping.map(() => 1));
    expect(await counts(finished)).toEqual(finished.map(() => 0));
    expect(await counts(uncovered)).toEqual(uncovered.map(() => 1));
    expect(await counts(legacy)).toEqual(legacy.map(() => 1));
    for (const runId of [...uncovered, ...legacy]) {
      const [wake] = await messagesOf(keyPrefix, runId);
      expect(JSON.parse(wake!.body)).toEqual({ runId, runSpecVersion: SPEC9 });
      expect(wake!.dep).toBe('dpl_v1');
      const { wgen, cgen } = await generationsOf(keyPrefix, runId);
      expect(cgen).toBe(wgen);
    }

    // Starting again, from every process, adds nothing.
    await Promise.all(starters.map((s) => s.start()));
    const again = starters.map(() => world(keyPrefix));
    await Promise.all(again.map((s) => s.start()));
    expect(await counts(uncovered)).toEqual(uncovered.map(() => 1));
    expect(await counts(legacy)).toEqual(legacy.map(() => 1));
    expect(await counts(covered)).toEqual(covered.map(() => 0));
  });

  it('respects skipWorkers and the grace for a producer still sending', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(setup, 'dpl_v1');
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(0);
    // A producer that never consumes never sweeps.
    await world(keyPrefix, { skipWorkers: true }).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(0);
    // Its run_created is younger than the grace: its own send may follow.
    await world(keyPrefix, { recoveryGraceMs: 60_000 }).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(0);
    await world(keyPrefix).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(1);
  });

  it('records generations only for work that needs the orchestrator, and coverage only for immediate wakes', async () => {
    const keyPrefix = uniquePrefix('rec');
    const w = world(keyPrefix, { skipWorkers: true });
    const create = createOf(w);
    const early = newRunId();
    // A start that precedes its run covers its creation.
    await w.queue(
      QUEUE,
      {
        runId: early,
        runInput: {
          input: new Uint8Array([1]),
          deploymentId: 'dpl_v1',
          workflowName: 'wf',
          specVersion: SPEC9,
        },
      },
      { deploymentId: 'dpl_v1' }
    );
    expect(await generationsOf(keyPrefix, early)).toEqual({ cgen: '1' });
    expect(await redis.pttl(`${keyPrefix}:{${early}}:orch`)).toBeGreaterThan(0);
    await create(
      early,
      event('run_created', {
        specVersion: SPEC9,
        eventData: {
          deploymentId: 'dpl_v1',
          workflowName: 'wf',
          input: new Uint8Array([1]),
        },
      })
    );
    expect(await generationsOf(keyPrefix, early)).toMatchObject({
      wgen: '1',
      cgen: '1',
    });
    expect(await redis.pttl(`${keyPrefix}:{${early}}:orch`)).toBe(-1);

    const runId = await newRun(w, 'dpl_v1');
    const gen = async () => (await generationsOf(keyPrefix, runId)).wgen;
    expect(await gen()).toBe('1');
    // The orchestrator's own (in-band) writes are covered by its delivery.
    const fence = {
      inBand: true,
      expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION + 1,
    };
    await create(
      runId,
      event('step_created', {
        specVersion: SPEC9,
        correlationId: 'step_1',
        eventData: { stepName: 'add', input: new Uint8Array([1]) },
      }),
      fence
    );
    const hook = await newHook(w, runId);
    expect(await gen()).toBe('1');
    // A background step's outcome and a resume are recorded.
    await create(
      runId,
      event('step_started', { specVersion: SPEC9, correlationId: 'step_1' })
    );
    await create(
      runId,
      event('step_completed', {
        specVersion: SPEC9,
        correlationId: 'step_1',
        eventData: { result: new Uint8Array([3]) },
      })
    );
    expect(await gen()).toBe('2');
    await resumeWithoutWake(w, runId, hook);
    expect(await gen()).toBe('3');
    // A delayed timer and a step message cover nothing; a wake does.
    await w.queue(
      QUEUE,
      { runId, runSpecVersion: SPEC9 },
      { delaySeconds: 60 }
    );
    await w.queue(QUEUE, { runId, stepId: 'step_2', runSpecVersion: SPEC9 });
    expect((await generationsOf(keyPrefix, runId)).cgen).toBeUndefined();
    await w.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('3');

    // A forced claim of its hook's token is work for the victim.
    const claimer = await newRun(w, 'dpl_v1');
    await create(
      claimer,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        eventData: { token: hook.token, force: true },
      })
    );
    expect(await gen()).toBe('4');
    // A finished run needs nothing.
    await create(
      runId,
      event('run_completed', {
        specVersion: SPEC9,
        eventData: { output: new Uint8Array([1]) },
      })
    );
    expect(await generationsOf(keyPrefix, runId)).toEqual({});
  });

  it('wakes a new generation after an older one parked, and leaves the parking alone', async () => {
    const keyPrefix = uniquePrefix('rec');
    const w = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(w, 'dpl_v1');
    const hook = await newHook(w, runId);
    const { messageId: failing } = await w.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    // Its deliveries kept failing: parked under its generation.
    const run = async (
      script: typeof QUEUE_CLAIM,
      ...args: (string | number)[]
    ) =>
      unwrapReply(
        script,
        await evalScript(redis, script, [], [keyPrefix, ...args])
      );
    const [, [id, lease]] = (await run(
      QUEUE_CLAIM,
      10,
      60_000,
      200,
      'p',
      '0',
      PREFIX
    )) as [unknown, [string, string]];
    expect(id).toBe(failing);
    expect(
      (
        await run(
          QUEUE_PARK,
          id,
          lease,
          'attempts_exhausted',
          'http_error',
          'failures',
          '0',
          '',
          0,
          0
        )
      )[0]
    ).toBe('parked');

    // Nothing new: the parking is not redriven.
    const sweeper = world(keyPrefix);
    await sweeper.start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(1);

    // A resume whose producer never sent: a recovery wake runs it.
    await resumeWithoutWake(w, runId, hook);
    const seen = record(sweeper);
    await sweeper.start();
    await until(
      () => seen.of(runId).length,
      (n) => n === 1
    );
    const page = await w.listParkedMessages();
    expect(page.messages.map((m) => m.messageId)).toEqual([failing]);
    const left = await until(
      () => messagesOf(keyPrefix, runId),
      (messages) => messages.length === 1
    );
    expect(left[0]).toMatchObject({ state: 'parked' });
  });

  it('lets a newer wake survive the ACK of the delivery it raced', async () => {
    const keyPrefix = uniquePrefix('rec');
    const w = world(keyPrefix);
    const runId = await newRun(w, 'dpl_v1');
    const hook = await newHook(w, runId);
    let release!: () => void;
    const holding = new Promise<void>((resolve) => {
      release = resolve;
    });
    let first = true;
    const seen = record(w, async () => {
      if (!first) return;
      first = false;
      await holding;
    });
    await w.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    await w.start();
    await until(
      () => seen.of(runId).length,
      (n) => n === 1
    );
    // A resume commits and wakes the run while its delivery runs; the
    // first delivery read the log before it.
    await resumeWithoutWake(w, runId, hook);
    await w.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    release();
    await until(
      () => seen.of(runId).length,
      (n) => n === 2
    );
    await until(
      () => messagesOf(keyPrefix, runId),
      (messages) => messages.length === 0
    );
    const { wgen, cgen } = await generationsOf(keyPrefix, runId);
    expect(cgen).toBe(wgen);
    // Covered: a sweep adds nothing.
    await world(keyPrefix, { skipWorkers: false }).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(0);
  });

  it('resumes a sweep whose coordinator lapsed from its cursor, and waits for a live one', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runs: string[] = [];
    for (let i = 0; i < 4; i++) {
      const runId = await newRun(setup, 'dpl_v1');
      await redis.del(`${keyPrefix}:{${runId}}:orch`);
      runs.push(runId);
    }
    // Sweeps read run ids in byte order.
    runs.sort();
    const key = `${keyPrefix}:q:recovery`;
    const time = async () => {
      const [s, us] = await redis.time();
      return Number(s) * 1000 + Math.floor(Number(us) / 1000);
    };
    // A live coordinator elsewhere: this start leaves the sweep to it.
    await redis.hset(
      key,
      'owner',
      'other',
      'until',
      (await time()) + 60_000,
      'cursor',
      runs[1]!
    );
    await world(keyPrefix).start();
    expect(
      await Promise.all(
        runs.map(async (r) => (await messagesOf(keyPrefix, r)).length)
      )
    ).toEqual([0, 0, 0, 0]);
    // It lapsed: the next start takes over after its cursor.
    await redis.hset(key, 'until', (await time()) - 1);
    await world(keyPrefix).start();
    expect(
      await Promise.all(
        runs.map(async (r) => (await messagesOf(keyPrefix, r)).length)
      )
    ).toEqual([0, 0, 1, 1]);
    expect(await redis.hmget(key, 'owner', 'cursor')).toEqual([null, null]);
    // The following sweep starts over and covers the rest.
    await world(keyPrefix).start();
    expect(
      await Promise.all(
        runs.map(async (r) => (await messagesOf(keyPrefix, r)).length)
      )
    ).toEqual([1, 1, 1, 1]);
  });

  it('sweeps in bounded pages under one renewed lease', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runs: string[] = [];
    for (let i = 0; i < 230; i++) runs.push(await newRun(setup, 'dpl_v1'));
    // More runs than one page: the sweep renews its lease page by page.
    expect(runs.length).toBeGreaterThan(2 * RECOVERY_PAGE_SIZE);
    await world(keyPrefix).start();
    const counts = await Promise.all(
      runs.map(async (r) => (await messagesOf(keyPrefix, r)).length)
    );
    expect(counts.every((n) => n === 1)).toBe(true);
    expect(
      await redis.hmget(`${keyPrefix}:q:recovery`, 'owner', 'cursor')
    ).toEqual([null, null]);
  });

  it('repairs periodically in a lazily started consumer', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const stranded = await newRun(setup, 'dpl_v1');
    const lazy = world(keyPrefix, { recoveryIntervalMs: 100 });
    const seen = record(lazy);
    // No start(): the first send starts this process's consumers.
    const other = await newRun(setup, 'dpl_v1');
    await lazy.queue(QUEUE, { runId: other, runSpecVersion: SPEC9 });
    await until(
      () => seen.of(stranded).length,
      (n) => n === 1
    );
  });

  it('routes a recovery wake to the run’s namespace and deployment', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(setup, 'dpl_v1', {
      executionContext: { queueNamespace: 'ns1' },
    });
    await world(keyPrefix, strict('dpl_v2')).start();
    const [wake] = await messagesOf(keyPrefix, runId);
    expect(wake).toMatchObject({
      queue: `${getQueueTopicPrefix('workflow', 'ns1')}wf`,
      dep: 'dpl_v1',
      state: 'due',
    });
  });
});

describe('routing by the stored run', () => {
  /** Stores a run pinned to `deploymentId`, as `start()` writes it. */
  const store = (w: RedisWorld, runId: string, deploymentId: string) =>
    createOf(w)(
      runId,
      event('run_created', {
        specVersion: SPEC9,
        eventData: {
          deploymentId,
          workflowName: 'wf',
          input: new Uint8Array([1]),
        },
      })
    );

  /**
   * Build 2's sends for runs not stored yet: a start whose hint names
   * build 2, and a wake, a timer and a step message that name no build.
   * Both runs are then stored pinned to build 1.
   */
  async function sentBeforeTheirRuns(keyPrefix: string) {
    const producer = world(keyPrefix, {
      ...strict('dpl_v2'),
      skipWorkers: true,
    });
    const started = newRunId();
    const woken = newRunId();
    await producer.queue(
      QUEUE,
      {
        runId: started,
        runInput: {
          input: new Uint8Array([1]),
          deploymentId: 'dpl_v2',
          workflowName: 'wf',
          specVersion: SPEC9,
        },
      },
      { deploymentId: 'dpl_v2' }
    );
    await producer.queue(QUEUE, { runId: woken, runSpecVersion: SPEC9 });
    await producer.queue(
      QUEUE,
      { runId: woken, runSpecVersion: SPEC9 },
      { delaySeconds: 0.4, idempotencyKey: `wait:${woken}:1` }
    );
    await producer.queue(
      QUEUE,
      { runId: woken, stepId: 'step_1', runSpecVersion: SPEC9 },
      { idempotencyKey: `step:${woken}:step_1` }
    );
    // The start keeps its own hint; the others are never given the
    // sender's build.
    expect((await messagesOf(keyPrefix, started)).map((m) => m.dep)).toEqual([
      'dpl_v2',
    ]);
    const unrouted = await messagesOf(keyPrefix, woken);
    expect(unrouted.map((m) => m.dep)).toEqual(['', '', '']);
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v2`)).toBe(1);
    // The start covered its run's creation under the stale hint.
    await store(producer, started, 'dpl_v1');
    await store(producer, woken, 'dpl_v1');
    expect(await generationsOf(keyPrefix, started)).toMatchObject({
      wgen: '1',
      cgen: '1',
    });
    return { started, woken };
  }

  const routed = async (keyPrefix: string, runIds: string[]) =>
    (await Promise.all(runIds.map((r) => messagesOf(keyPrefix, r)))).flat();

  it('prevents a stale SDK run context from rerouting a corrected claim back to the wrong build', async () => {
    const keyPrefix = uniquePrefix('stale-context');
    const producer = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(producer, 'dpl_v1');
    // A shared producer can have cached an old identity before strict cutover.
    await producer.queue(QUEUE, {
      runId,
      stepId: 'step_stale',
      runSpecVersion: SPEC9,
      runContext: { deploymentId: 'dpl_v2', specVersion: SPEC9 },
    });
    const worker = world(keyPrefix, strict('dpl_v1'));
    const identities: string[] = [];
    record(worker, async (body) => {
      if (body.stepId !== 'step_stale') return;
      const cached = body.runContext as { deploymentId: string } | undefined;
      const identity = cached ?? (await worker.runs.get(runId));
      identities.push(identity.deploymentId);
    });
    await worker.start();
    await until(
      () => messagesOf(keyPrefix, runId),
      (rows) => rows.length === 0
    );
    expect(identities).toEqual(['dpl_v1']);
  });

  it('keeps a present build from runs another build stored after their messages were sent', async () => {
    const keyPrefix = uniquePrefix('route');
    const { started, woken } = await sentBeforeTheirRuns(keyPrefix);
    const v2 = world(keyPrefix, strict('dpl_v2'));
    const seen2 = record(v2);
    await v2.start();
    // Build 2's claim and its index repair move every row to its run's build.
    const rows = await until(
      () => routed(keyPrefix, [started, woken]),
      (all) => all.every((m) => m.dep === 'dpl_v1')
    );
    // The four sent, and build 2's startup recovery wake for the woken run:
    // its wake was sent before the run existed, so it covered nothing.
    expect(rows).toHaveLength(5);
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v2`)).toBe(0);
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v2:${PREFIX}`)).toBe(0);
    await until(
      () => redis.zcard(`${keyPrefix}:q:dd:dpl_v1`),
      (n) => n === 5
    );
    // Past the timer and several polls: build 2 ran nothing.
    await sleep(700);
    expect(seen2.seen).toEqual([]);

    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => routed(keyPrefix, [started, woken]),
      (left) => left.length === 0
    );
    expect(seen1.of(started)).toContainEqual(
      expect.objectContaining({
        runInput: expect.objectContaining({ deploymentId: 'dpl_v1' }),
      })
    );
    expect(seen1.of(woken).some((body) => body.stepId === 'step_1')).toBe(true);
    expect(seen2.seen).toEqual([]);
  });

  it('repairs them, delayed and legacy rows included, with the build they named absent', async () => {
    const keyPrefix = uniquePrefix('route');
    const { started, woken } = await sentBeforeTheirRuns(keyPrefix);
    // An older producer's row for a run not stored yet: no deployment, no
    // run id, only the global index.
    const setup = world(keyPrefix, { skipWorkers: true });
    const legacy = newRunId();
    const messageId = (
      await setup.queue(QUEUE, { runId: legacy, runSpecVersion: SPEC9 })
    ).messageId!;
    await redis.hdel(`${keyPrefix}:q:msg:${messageId}`, 'dep', 'runId');
    await redis.zrem(`${keyPrefix}:q:due:${PREFIX}`, messageId);
    await store(setup, legacy, 'dpl_v1');

    // Only build 1 runs; build 2 never comes back.
    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => routed(keyPrefix, [started, woken, legacy]),
      (left) => left.length === 0
    );
    expect(seen1.of(started).length).toBeGreaterThan(0);
    expect(seen1.of(woken).some((body) => body.stepId === 'step_1')).toBe(true);
    expect(seen1.of(legacy).length).toBeGreaterThan(0);
  });

  it('leaves a run pinned to a missing build pending, and routes a parked row by its run on redrive', async () => {
    const keyPrefix = uniquePrefix('route');
    const producer = world(keyPrefix, {
      ...strict('dpl_v2'),
      skipWorkers: true,
    });
    const runId = newRunId();
    const { messageId: sent } = await producer.queue(
      QUEUE,
      {
        runId,
        runInput: {
          input: new Uint8Array([1]),
          deploymentId: 'dpl_v2',
          workflowName: 'wf',
          specVersion: SPEC9,
        },
      },
      { deploymentId: 'dpl_v2' }
    );
    const messageId = sent!;
    // Delivered and parked under its hint, before its run was stored.
    const [, [id, lease]] = unwrapReply(
      QUEUE_CLAIM,
      await evalScript(
        redis,
        QUEUE_CLAIM,
        [],
        [keyPrefix, 10, 60_000, 200, 'p', '0:dpl_v2', PREFIX]
      )
    ) as [unknown, [string, string]];
    expect(id).toBe(messageId);
    const [status, generation] = unwrapReply(
      QUEUE_PARK,
      await evalScript(
        redis,
        QUEUE_PARK,
        [],
        [
          keyPrefix,
          id,
          lease,
          'attempts_exhausted',
          'http_error',
          'failures',
          '0',
          '',
          0,
          0,
        ]
      )
    );
    expect(status).toBe('parked');
    await store(producer, runId, 'dpl_v3');

    // Build 2 runs; build 3 does not exist yet.
    const v2 = world(keyPrefix, strict('dpl_v2'));
    const seen2 = record(v2);
    await v2.start();
    expect(
      await producer.redriveParkedMessage({
        messageId,
        generation: Number(generation),
      })
    ).toEqual({ status: 'redriven' });
    await sleep(500);
    expect(seen2.seen).toEqual([]);
    const [row] = await messagesOf(keyPrefix, runId);
    expect(row).toMatchObject({ dep: 'dpl_v3', state: 'due' });
    expect(await redis.zscore(`${keyPrefix}:q:dd:dpl_v3`, messageId)).not.toBe(
      null
    );
    expect(await redis.zcard(`${keyPrefix}:q:dd:dpl_v2`)).toBe(0);

    const v3 = world(keyPrefix, strict('dpl_v3'));
    const seen3 = record(v3);
    await v3.start();
    await until(
      () => seen3.of(runId).length,
      (n) => n === 1
    );
  });

  it('lets shared consumers take messages that name no build', async () => {
    const keyPrefix = uniquePrefix('route');
    const { started, woken } = await sentBeforeTheirRuns(keyPrefix);
    const shared = world(keyPrefix);
    expect(shared.capabilities?.deploymentAffinity).toBeUndefined();
    const seen = record(shared);
    await shared.start();
    await until(
      () => routed(keyPrefix, [started, woken]),
      (left) => left.length === 0
    );
    expect(seen.of(started).length).toBeGreaterThan(0);
    expect(seen.of(woken).length).toBeGreaterThan(0);
  });
});

describe('recovery coverage and shutdown', () => {
  it('counts only orchestrator wakes as coverage, not other messages that carry the run id', async () => {
    const keyPrefix = uniquePrefix('rec');
    const w = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(w, 'dpl_v1');
    const hook = await newHook(w, runId);
    await w.queue(QUEUE, { runId, runSpecVersion: SPEC9 });
    // A resume whose producer died before its wake: generation 2.
    await resumeWithoutWake(w, runId, hook);
    const before = await generationsOf(keyPrefix, runId);
    expect(before).toMatchObject({ wgen: '2', cgen: '1' });
    await w.queue(
      QUEUE,
      { runId, stepId: 'step_9', stepName: 'add', runSpecVersion: SPEC9 },
      { idempotencyKey: `step:${runId}:step_9` }
    );
    await w.queue(`${PREFIX}health_check` as ValidQueueName, {
      __healthCheck: true,
      correlationId: 'probe',
      runId,
    });
    await w.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
      waitContinuation: {
        correlationId: 'wait_9',
        attempt: 1,
        resumeAtMs: Date.now() + 60_000,
      },
    });
    await w.queue(QUEUE, { runId, runSpecVersion: SPEC9, invoke: true });
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('1');
    const queued = (await messagesOf(keyPrefix, runId)).length;

    // A sweep still wakes the run, once.
    await world(keyPrefix).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(queued + 1);
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('2');
  });

  it('quiesces the queue and a sweep at once on close, while a recovery page is still out', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const stranded = await newRun(setup, 'dpl_v1');
    const w = world(keyPrefix);
    const seen = record(w);
    // The sweep's first page waits until the test releases it.
    const list = w.runs.list.bind(w.runs);
    let listed!: () => void;
    const reading = new Promise<void>((resolve) => {
      listed = resolve;
    });
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    w.runs.list = (async (params: Parameters<typeof list>[0]) => {
      const page = await list(params);
      listed();
      await held;
      return page;
    }) as typeof w.runs.list;
    const starting = w.start();
    await reading;

    const closedAt = performance.now();
    const closing = w.close();
    // Sent while the page is out: a closing process claims nothing.
    const other = await newRun(setup, 'dpl_v1');
    await setup.queue(QUEUE, { runId: other, runSpecVersion: SPEC9 });
    await sleep(400);
    expect(seen.seen).toEqual([]);
    release();
    await closing;
    await starting;
    // Well inside the one budget (drain 0 + one visibility timeout).
    expect(performance.now() - closedAt).toBeLessThan(5_000);
    // The page came back after close: the sweep sent no wake from it.
    expect(await messagesOf(keyPrefix, stranded)).toEqual([]);
    expect(await messagesOf(keyPrefix, other)).toMatchObject([
      { state: 'due' },
    ]);
    expect(seen.seen).toEqual([]);
    // Its cursor and lease are left for the next sweep, which wakes it.
    expect(
      await redis.hmget(`${keyPrefix}:q:recovery`, 'owner', 'cursor')
    ).toEqual([null, null]);
    await world(keyPrefix).start();
    expect(await messagesOf(keyPrefix, stranded)).toHaveLength(1);
  });
});

interface Report {
  type:
    | 'ready'
    | 'entered'
    | 'answered'
    | 'warn'
    | 'committed'
    | 'resent'
    | 'armed';
  messageId?: string;
  runId?: string;
  stepId?: string;
  deliveryCount?: number;
}

/** A compiled worker in a child process (see `test/fixtures/worker.mjs`). */
function spawn(
  keyPrefix: string,
  mode: 'ack' | 'hang' | 'complete' | 'orchestrate',
  extra: Record<string, string> = {}
) {
  const {
    PORT: _port,
    WORKFLOW_LOCAL_BASE_URL: _baseUrl,
    ...env
  } = process.env;
  const child = fork(FIXTURE, [], {
    env: {
      ...env,
      WORKER_REDIS_URL: inject('redisUrl'),
      WORKER_KEY_PREFIX: keyPrefix,
      WORKER_QUEUE_PREFIX: PREFIX,
      WORKER_VISIBILITY_MS: '700',
      WORKER_MODE: mode,
      WORKER_RECOVERY_GRACE_MS: '0',
      WORKER_RECOVERY_INTERVAL_MS: '0',
      ...extra,
    },
    stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
  });
  children.push(child);
  child.stderr?.resume();
  const reports: Report[] = [];
  const waiters = new Set<() => void>();
  child.on('message', (message: Report) => {
    reports.push(message);
    for (const wake of waiters) wake();
  });
  const exited = new Promise<unknown>((resolve) => child.once('exit', resolve));
  const next = (match: (report: Report) => boolean, timeoutMs = 15_000) =>
    new Promise<Report>((resolve, reject) => {
      const check = () => {
        const found = reports.find(match);
        if (!found) return;
        cleanup();
        resolve(found);
      };
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`No matching report; got ${JSON.stringify(reports)}`));
      }, timeoutMs);
      const cleanup = () => {
        clearTimeout(timer);
        waiters.delete(check);
      };
      waiters.add(check);
      check();
    });
  return { child, reports, next, exited };
}

describe('crash gaps, with real processes', () => {
  beforeAll(() => {
    if (!existsSync(BUILT)) {
      throw new Error('Run `pnpm build` first: this test forks dist/index.js');
    }
  });

  it('finishes work whose producer died between its commit and its send, without new traffic', async () => {
    const keyPrefix = uniquePrefix('crash');
    const setup = world(keyPrefix, { skipWorkers: true });
    // A resume committed, then the process died before its wake.
    const resumed = await newRun(setup, 'dpl_v1');
    const hook = await newHook(setup, resumed);
    // Its last wake was delivered before the resume.
    const delivered = createTestQueue({ keyPrefix });
    const acked = recordDeliveries(delivered.queue, () => undefined, PREFIX);
    await setup.queue(QUEUE, { runId: resumed, runSpecVersion: SPEC9 });
    await delivered.queue.start();
    await until(
      () => acked.deliveries.length,
      (n) => n === 1
    );
    await delivered.close();
    const producer = spawn(keyPrefix, 'ack', {
      WORKER_ACTION: 'commit',
      WORKER_RUN_ID: resumed,
      WORKER_EVENT: JSON.stringify({
        eventType: 'hook_received',
        correlationId: hook.hookId,
        eventData: { token: hook.token, payload: 'resumed' },
      }),
    });
    await producer.next((r) => r.type === 'committed');
    producer.child.kill('SIGKILL');
    await producer.exited;
    // A start whose run_created committed, then its process died.
    const created = newRunId();
    const starter = spawn(keyPrefix, 'ack', {
      WORKER_ACTION: 'commit',
      WORKER_RUN_ID: created,
      WORKER_EVENT: JSON.stringify({
        eventType: 'run_created',
        specVersion: SPEC9,
        eventData: { deploymentId: 'dpl_v1', workflowName: 'wf', input: 'x' },
      }),
    });
    await starter.next((r) => r.type === 'committed');
    starter.child.kill('SIGKILL');
    await starter.exited;
    expect(await messagesOf(keyPrefix, resumed)).toHaveLength(0);
    expect(await messagesOf(keyPrefix, created)).toHaveLength(0);

    // A restarted build, and no producer.
    const worker = spawn(keyPrefix, 'complete', {
      WORKER_DEPLOYMENT_ID: 'dpl_v1',
      WORKER_ROUTING: 'strict',
    });
    await worker.next((r) => r.type === 'ready');
    for (const runId of [resumed, created]) {
      await until(
        () => setup.runs.get(runId),
        (run) => run.status === 'completed'
      );
    }
    await until(
      async () =>
        (await messagesOf(keyPrefix, resumed)).length +
        (await messagesOf(keyPrefix, created)).length,
      (n) => n === 0
    );
    // Another restart recreates nothing: finished runs stay finished.
    const successor = spawn(keyPrefix, 'complete', {
      WORKER_DEPLOYMENT_ID: 'dpl_v1',
      WORKER_ROUTING: 'strict',
    });
    await successor.next((r) => r.type === 'ready');
    expect(await messagesOf(keyPrefix, resumed)).toHaveLength(0);
    expect(await messagesOf(keyPrefix, created)).toHaveLength(0);
    expect(worker.reports.filter((r) => r.type === 'entered')).toHaveLength(2);
    expect(successor.reports.filter((r) => r.type === 'entered')).toHaveLength(
      0
    );
    expect(
      (await setup.runs.list({ pagination: { limit: 10 } })).data
    ).toHaveLength(2);
  });

  it('redelivers a delivery cut off after dispatch, with no duplicate recovery wake', async () => {
    const keyPrefix = uniquePrefix('crash');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(setup, 'dpl_v1');
    const { messageId } = await setup.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    const dying = spawn(keyPrefix, 'hang', strictEnv('dpl_v1'));
    await dying.next((r) => r.type === 'entered' && r.messageId === messageId);
    dying.child.kill('SIGKILL');
    await dying.exited;

    const successor = spawn(keyPrefix, 'complete', strictEnv('dpl_v1'));
    await successor.next((r) => r.type === 'ready');
    // Covered by the message whose lease lapses: no second message.
    expect((await messagesOf(keyPrefix, runId)).map((m) => m.id)).toEqual([
      `${keyPrefix}:q:msg:${messageId}`,
    ]);
    const redelivered = await successor.next((r) => r.type === 'entered');
    expect(redelivered).toMatchObject({ messageId, deliveryCount: 2 });
    await until(
      () => setup.runs.get(runId),
      (run) => run.status === 'completed'
    );
    expect(successor.reports.filter((r) => r.type === 'entered')).toHaveLength(
      1
    );
  });

  /**
   * An orchestrator delivery commits a `step_created` or `wait_created` in
   * band and dies before it sends the step or arms the timer. Nothing in
   * the log says the send is missing, and only a delivery that is not its
   * message's first re-sends a step, and only the wait's creator message
   * arms its timer (`creator-rules.ts`). So the queue must redeliver that
   * same message (`deliveryCount` 2), and recovery must not answer with a
   * fresh wake: a first delivery of another message re-arms neither.
   */
  async function crashAfterInBandCommit(program: 'step' | 'wait') {
    const keyPrefix = uniquePrefix('crash');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(setup, 'dpl_v1', { started: false });
    const { messageId } = await setup.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    const env = {
      ...strictEnv('dpl_v1'),
      WORKER_PROGRAM: program,
      WORKER_WAIT_MS: '2500',
    };
    const dying = spawn(keyPrefix, 'orchestrate', {
      ...env,
      WORKER_CRASH: 'after-commit',
    });
    await dying.next(
      (r) => r.type === 'committed' && r.messageId === messageId
    );
    dying.child.kill('SIGKILL');
    await dying.exited;

    const created = program === 'step' ? 'step_created' : 'wait_created';
    const log = await setup.events.list({ runId, pagination: { limit: 100 } });
    expect(log.data.map((e) => e.eventType)).toEqual([
      'run_created',
      'run_started',
      created,
    ]);
    // Only the dead delivery's message: no step message, no timer, and the
    // in-band commit added no generation for recovery to answer.
    const left = await messagesOf(keyPrefix, runId);
    expect(left.map((m) => [m.id, m.state])).toEqual([
      [`${keyPrefix}:q:msg:${messageId}`, 'inflight'],
    ]);
    expect(await generationsOf(keyPrefix, runId)).toMatchObject({
      wgen: '1',
      cgen: '1',
    });

    // A restarted build with recovery sweeping; no producer, no new traffic.
    const successor = spawn(keyPrefix, 'orchestrate', {
      ...env,
      WORKER_RECOVERY_INTERVAL_MS: '200',
    });
    await until(
      () => setup.runs.get(runId),
      (run) => run.status === 'completed',
      15_000
    );
    const orchestrator = successor.reports.filter(
      (r) => r.type === 'entered' && r.stepId === undefined
    );
    // The first delivery after the crash is the creator's own message.
    expect(orchestrator[0]).toMatchObject({ messageId, deliveryCount: 2 });
    await until(
      () => messagesOf(keyPrefix, runId),
      (messages) => messages.length === 0
    );
    return { successor, setup, runId, messageId, keyPrefix };
  }

  it('re-sends a background step whose in-band step_created committed before its delivery died', async () => {
    const { successor, setup, runId, messageId } =
      await crashAfterInBandCommit('step');
    expect(successor.reports.filter((r) => r.type === 'resent')).toEqual([
      { type: 'resent', messageId, stepId: 'step_1' },
    ]);
    const steps = successor.reports.filter(
      (r) => r.type === 'entered' && r.stepId === 'step_1'
    );
    expect(steps).toHaveLength(1);
    const log = await setup.events.list({ runId, pagination: { limit: 100 } });
    expect(log.data.map((e) => e.eventType)).toEqual([
      'run_created',
      'run_started',
      'step_created',
      'step_started',
      'step_completed',
      'run_completed',
    ]);
  });

  it('recovers a crash between the SDK timer send and wait_created without a second timer', async () => {
    const keyPrefix = uniquePrefix('timer-first');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(setup, 'dpl_v1', { started: false });
    const { messageId } = await setup.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    const env = {
      ...strictEnv('dpl_v1'),
      WORKER_PROGRAM: 'timer-first',
      WORKER_RESUME_AT: String(Date.now() + 3000),
    };
    const dying = spawn(keyPrefix, 'orchestrate', {
      ...env,
      WORKER_CRASH: 'after-arm',
    });
    await dying.next((r) => r.type === 'armed' && r.messageId === messageId);
    dying.child.kill('SIGKILL');
    await dying.exited;
    const messages = await messagesOf(keyPrefix, runId);
    expect(messages).toHaveLength(2);
    const timer = messages.find((m) => m.idem === `wait:${runId}:wait_1`);
    expect(timer?.state).toBe('due');
    expect(
      (await setup.events.list({ runId })).data.map((e) => e.eventType)
    ).toEqual(['run_created', 'run_started']);
    const successor = spawn(keyPrefix, 'orchestrate', env);
    await until(
      () => messagesOf(keyPrefix, runId),
      (rows) => rows.length === 0,
      15000
    );
    const entered = successor.reports.filter((r) => r.type === 'entered');
    expect(entered).toMatchObject([
      { messageId, deliveryCount: 2 },
      { messageId: timer!.id!.split(':').at(-1), deliveryCount: 1 },
    ]);
    expect(
      (await setup.events.list({ runId })).data.map((e) => e.eventType)
    ).toEqual([
      'run_created',
      'run_started',
      'wait_created',
      'wait_completed',
      'run_completed',
    ]);
  });

  it('also handles a synthetic commit-before-timer crash', async () => {
    const { successor, setup, runId, messageId } =
      await crashAfterInBandCommit('wait');
    // The creator's redelivery armed it: no other delivery owns the chain.
    expect(successor.reports.filter((r) => r.type === 'armed')).toEqual([
      { type: 'armed', messageId },
    ]);
    const log = await setup.events.list({ runId, pagination: { limit: 100 } });
    const events = log.data.map((e) => e.eventType);
    expect(events).toEqual([
      'run_created',
      'run_started',
      'wait_created',
      'wait_completed',
      'run_completed',
    ]);
    const created = log.data[2]!;
    const completed = log.data[3]!;
    // Completed by the timer, not before the wait was due.
    expect(+new Date(completed.createdAt)).toBeGreaterThanOrEqual(
      +new Date((created.eventData as { resumeAt: Date }).resumeAt) - 50
    );
  });
});

function strictEnv(deploymentId: string) {
  return { WORKER_DEPLOYMENT_ID: deploymentId, WORKER_ROUTING: 'strict' };
}

describe('namespaces, legacy starts and sweep bounds', () => {
  const NSA = getQueueTopicPrefix('workflow', 'nsa') as QueuePrefix;
  const NSB = getQueueTopicPrefix('workflow', 'nsb') as QueuePrefix;
  const nsQueue = (p: QueuePrefix, name = 'wf') =>
    `${p}${name}` as ValidQueueName;

  it('sends an SDK-shaped wake to its run’s recorded namespace, and counts no other queue as coverage', async () => {
    const keyPrefix = uniquePrefix('ns');
    const w = world(keyPrefix, { skipWorkers: true });
    const create = createOf(w);
    const runId = await newRun(w, 'dpl_v1', {
      executionContext: { queueNamespace: 'nsa' },
    });
    expect(await redis.hget(`${keyPrefix}:{${runId}}:run`, 'queuePrefix')).toBe(
      NSA
    );
    // The start, on the run's own queue, covers its creation.
    await w.queue(nsQueue(NSA), { runId, runSpecVersion: SPEC9 });
    expect(await generationsOf(keyPrefix, runId)).toMatchObject({
      wgen: '1',
      cgen: '1',
    });
    const hook = await newHook(w, runId);
    await resumeWithoutWake(w, runId, hook);
    expect((await generationsOf(keyPrefix, runId)).wgen).toBe('2');

    // A pre-upgrade run has only the CBOR executionContext. Even a
    // resume before the first sweep must recover its own namespace.
    await redis.hdel(`${keyPrefix}:{${runId}}:run`, 'queuePrefix');
    // A producer whose default namespace is another app's: the wake moves to
    // the run's queue, gate and indexes, and covers the resume.
    const { messageId } = await w.queue(nsQueue(NSB), {
      runId,
      runSpecVersion: SPEC9,
    });
    expect(await redis.hget(`${keyPrefix}:{${runId}}:run`, 'queuePrefix')).toBe(
      NSA
    );
    const moved = await redis.hgetall(`${keyPrefix}:q:msg:${messageId}`);
    expect(moved).toMatchObject({
      queue: nsQueue(NSA),
      prefix: NSA,
      gate: `${NSA}${runId}`,
      dep: 'dpl_v1',
    });
    expect(
      await redis.zscore(`${keyPrefix}:q:dd:dpl_v1:${NSA}`, messageId!)
    ).not.toBeNull();
    expect(
      await redis.zscore(`${keyPrefix}:q:due:${NSB}`, messageId!)
    ).toBeNull();
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('2');

    // A forced claim of its token from a run of the other namespace: the
    // victim's wake, sent to the claimer's namespace, still reaches it.
    const claimer = await newRun(w, 'dpl_v1', {
      executionContext: { queueNamespace: 'nsb' },
    });
    await create(
      claimer,
      event('hook_created', {
        correlationId: `hook_${ulid()}`,
        eventData: { token: hook.token, force: true },
      })
    );
    expect((await generationsOf(keyPrefix, runId)).wgen).toBe('3');
    const victimWake = await w.queue(nsQueue(NSB), {
      runId,
      runSpecVersion: SPEC9,
    });
    expect(
      await redis.hget(`${keyPrefix}:q:msg:${victimWake.messageId}`, 'queue')
    ).toBe(nsQueue(NSA));
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('3');

    // Work no wake covers: a custom queue carrying the run id, or another
    // workflow's name, stays where it was sent and covers nothing.
    const hook2 = await newHook(w, runId);
    await resumeWithoutWake(w, runId, hook2);
    const custom = await w.queue(nsQueue(NSA, 'custom'), {
      runId,
      runSpecVersion: SPEC9,
    });
    expect(
      await redis.hmget(
        `${keyPrefix}:q:msg:${custom.messageId}`,
        'coalesce',
        'rerun'
      )
    ).toEqual(['0', '0']);
    const other = await w.queue(nsQueue(NSB, 'other'), {
      runId,
      runSpecVersion: SPEC9,
    });
    expect(
      await redis.hget(`${keyPrefix}:q:msg:${custom.messageId}`, 'queue')
    ).toBe(nsQueue(NSA, 'custom'));
    expect(
      await redis.hget(`${keyPrefix}:q:msg:${other.messageId}`, 'queue')
    ).toBe(nsQueue(NSB, 'other'));
    expect(await generationsOf(keyPrefix, runId)).toMatchObject({
      wgen: '4',
      cgen: '3',
    });
    // The sweep repairs it, on the run's queue.
    const onRunQueue = async () =>
      (await messagesOf(keyPrefix, runId)).filter(
        (m) => m.queue === nsQueue(NSA)
      ).length;
    const total = (await messagesOf(keyPrefix, runId)).length;
    const queued = await onRunQueue();
    await world(keyPrefix, strict('dpl_v2')).start();
    expect(await messagesOf(keyPrefix, runId)).toHaveLength(total + 1);
    expect(await onRunQueue()).toBe(queued + 1);
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('4');
  });

  it('leaves shared runs without a recorded namespace and custom targets where they were sent', async () => {
    const keyPrefix = uniquePrefix('ns');
    const w = world(keyPrefix, { skipWorkers: true });
    const runId = await newRun(w, 'redis');
    expect(
      await redis.hget(`${keyPrefix}:{${runId}}:run`, 'queuePrefix')
    ).toBeNull();
    const { messageId } = await w.queue(nsQueue(NSB), {
      runId,
      runSpecVersion: SPEC9,
    });
    expect(await redis.hget(`${keyPrefix}:q:msg:${messageId}`, 'queue')).toBe(
      nsQueue(NSB)
    );
    expect((await generationsOf(keyPrefix, runId)).cgen).toBe('1');
    // A shared consumer of a custom prefix takes it there.
    const consumer = world(keyPrefix);
    const seen: unknown[] = [];
    consumer.registerHandler(
      NSB,
      consumer.createQueueHandler(NSB, async (message) => {
        seen.push(message);
      })
    );
    await consumer.start();
    await until(
      () => seen.length,
      (n) => n === 1
    );
  });

  it('refuses to create a run strict routing cannot pin, before writing, for both halves of a start', async () => {
    const keyPrefix = uniquePrefix('ns');
    const v1 = world(keyPrefix, { ...strict('dpl_v1'), skipWorkers: true });
    const before = await queueState(keyPrefix);
    const runInput = (deploymentId: string) => ({
      input: new Uint8Array([1]),
      deploymentId,
      workflowName: 'wf',
      specVersion: SPEC9,
    });
    for (const deploymentId of [
      'redis',
      'latest',
      'dpl_v1@5.0.0',
      123 as unknown as string,
    ]) {
      const runId = newRunId();
      // As `start()` sends them: the run's creation and its queued start, in
      // parallel; then the queued copy's resilient start on delivery.
      const results = await Promise.allSettled([
        createOf(v1)(
          runId,
          event('run_created', {
            specVersion: SPEC9,
            eventData: runInput(deploymentId),
          })
        ),
        v1.queue(QUEUE, { runId, runInput: runInput(deploymentId) }),
        createOf(v1)(
          runId,
          event('run_started', {
            specVersion: SPEC9,
            eventData: runInput(deploymentId),
          })
        ),
      ]);
      for (const result of results) {
        expect(result).toMatchObject({
          status: 'rejected',
          reason: { status: 400, code: 'deployment-invalid' },
        });
      }
    }
    expect(await queueState(keyPrefix)).toEqual(before);

    // A run stored before strict routing is still read.
    const shared = world(keyPrefix, { skipWorkers: true });
    const legacy = await newRun(shared, 'redis', { started: false });
    expect((await v1.runs.get(legacy)).deploymentId).toBe('redis');
  });

  it('claims a legacy queued resilient start by the build its body names, without a new send', async () => {
    const keyPrefix = uniquePrefix('ns');
    const producer = world(keyPrefix, { skipWorkers: true });
    const runId = newRunId();
    const { messageId } = await producer.queue(QUEUE, {
      runId,
      runInput: {
        input: new Uint8Array([1]),
        deploymentId: 'dpl_v1',
        workflowName: 'wf',
        specVersion: SPEC9,
      },
    });
    // As an older producer wrote it: a run id field but no deployment,
    // only the global index, and no stored run.
    await redis.hdel(`${keyPrefix}:q:msg:${messageId}`, 'dep');
    await redis.del(
      `${keyPrefix}:q:due:${PREFIX}`,
      `${keyPrefix}:q:dd:dpl_v1`,
      `${keyPrefix}:q:dd:dpl_v1:${PREFIX}`
    );
    expect(await redis.hget(`${keyPrefix}:q:msg:${messageId}`, 'runId')).toBe(
      runId
    );

    // Another build's consumer leaves it alone, and records its build.
    const v2 = world(keyPrefix, strict('dpl_v2'));
    const seen2 = record(v2);
    await v2.start();
    await until(
      () => redis.hget(`${keyPrefix}:q:msg:${messageId}`, 'dep'),
      (dep) => dep === 'dpl_v1'
    );
    const v1 = world(keyPrefix, strict('dpl_v1'));
    const seen1 = record(v1);
    await v1.start();
    await until(
      () => seen1.of(runId).length,
      (n) => n === 1
    );
    expect(seen2.of(runId)).toEqual([]);
  });

  it('includes existing runs from a fast producer clock and stops before later arrivals', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const first = `wrun_${ulid(Date.now() + 60_000)}`;
    const later = `wrun_${ulid(Date.now() + 61_000)}`;
    const storeRun = (id: string) =>
      createOf(setup)(
        id,
        event('run_created', {
          specVersion: SPEC9,
          eventData: {
            workflowName: 'wf',
            deploymentId: 'dpl_v1',
            input: new Uint8Array([1]),
          },
        })
      );
    await storeRun(first);
    const worker = world(keyPrefix);
    const list = worker.runs.list.bind(worker.runs);
    let appended = false;
    worker.runs.list = (async (params: Parameters<typeof list>[0]) => {
      if (!appended) {
        appended = true;
        await storeRun(later);
      }
      return list(params);
    }) as typeof worker.runs.list;
    await worker.start();
    expect(await messagesOf(keyPrefix, first)).toHaveLength(1);
    expect(await messagesOf(keyPrefix, later)).toHaveLength(0);
    await world(keyPrefix).start();
    expect(await messagesOf(keyPrefix, later)).toHaveLength(1);
  });

  it('ends a sweep at the bound it began with, and gives a legacy cursor one', async () => {
    const keyPrefix = uniquePrefix('rec');
    const setup = world(keyPrefix, { skipWorkers: true });
    const runs: string[] = [];
    for (let i = 0; i < RECOVERY_PAGE_SIZE + 60; i++) {
      runs.push(await newRun(setup, 'dpl_v1'));
    }
    // Id order is the sweep's order.
    runs.sort();
    const woken = async (from: number, to: number) =>
      Promise.all(
        runs
          .slice(from, to)
          .map(async (r) => (await messagesOf(keyPrefix, r)).length)
      );
    // A sweep that began when run 120 was the newest, resumed after run 4:
    // the runs created since (steady arrivals) wait for the next sweep.
    await redis.hset(
      `${keyPrefix}:q:recovery`,
      'cursor',
      runs[4]!,
      'upper',
      runs[120]!
    );
    await world(keyPrefix).start();
    expect((await woken(0, 5)).every((n) => n === 0)).toBe(true);
    expect((await woken(5, 121)).every((n) => n === 1)).toBe(true);
    expect((await woken(121, runs.length)).every((n) => n === 0)).toBe(true);
    expect(
      await redis.hmget(`${keyPrefix}:q:recovery`, 'owner', 'cursor', 'upper')
    ).toEqual([null, null, null]);

    // A cursor stored before bounds existed takes one when resumed.
    await redis.hset(`${keyPrefix}:q:recovery`, 'cursor', runs[120]!);
    await world(keyPrefix).start();
    expect((await woken(0, runs.length)).slice(5).every((n) => n === 1)).toBe(
      true
    );
    expect(
      await redis.hmget(`${keyPrefix}:q:recovery`, 'owner', 'cursor', 'upper')
    ).toEqual([null, null, null]);
  });
});

describe('strict HTTP consumers of one deployment in two namespaces', () => {
  beforeAll(() => {
    if (!existsSync(BUILT)) {
      throw new Error('Run `pnpm build` first: this test forks dist/index.js');
    }
  });

  it('claim only their own flow prefix', async () => {
    const keyPrefix = uniquePrefix('ns');
    const producer = world(keyPrefix, { skipWorkers: true });
    const NSA = getQueueTopicPrefix('workflow', 'nsa');
    const NSB = getQueueTopicPrefix('workflow', 'nsb');
    const a = await newRun(producer, 'dpl_v1', {
      executionContext: { queueNamespace: 'nsa' },
    });
    const bs: string[] = [];
    for (let i = 0; i < 4; i++) {
      bs.push(
        await newRun(producer, 'dpl_v1', {
          executionContext: { queueNamespace: 'nsb' },
        })
      );
    }
    const worker = (namespace: string, prefix: string) =>
      spawn(keyPrefix, 'ack', {
        WORKER_RECOVERY_GRACE_MS: '60000',
        WORKER_HTTP: '1',
        WORKER_DEPLOYMENT_ID: 'dpl_v1',
        WORKER_ROUTING: 'strict',
        WORKER_QUEUE_PREFIX: prefix,
        WORKFLOW_QUEUE_NAMESPACE: namespace,
      });
    const wa = worker('nsa', NSA);
    const wb = worker('nsb', NSB);
    await Promise.all([
      wa.next((r) => r.type === 'ready'),
      wb.next((r) => r.type === 'ready'),
    ]);
    for (const b of bs) {
      await producer.queue(`${NSB}wf` as ValidQueueName, {
        runId: b,
        runSpecVersion: SPEC9,
      });
    }
    await producer.queue(`${NSA}wf` as ValidQueueName, {
      runId: a,
      runSpecVersion: SPEC9,
    });
    const entered = (w: typeof wa) =>
      w.reports.filter((r) => r.type === 'entered');
    await until(
      () => entered(wa).length + entered(wb).length,
      (n) => n === 5
    );
    await sleep(300);
    expect(entered(wa).map((r) => r.runId)).toEqual([a]);
    expect(
      entered(wb)
        .map((r) => r.runId)
        .sort()
    ).toEqual([...bs].sort());
    // No delivery was refused by the other namespace's route.
    expect(
      [...entered(wa), ...entered(wb)].every((r) => r.deliveryCount === 1)
    ).toBe(true);
  });
});
