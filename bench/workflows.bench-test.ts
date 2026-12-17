import { execFileSync, spawn } from 'node:child_process';
import {
  appendFileSync,
  closeSync,
  existsSync,
  openSync,
  realpathSync,
} from 'node:fs';
import {
  cp,
  mkdir,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { createRequire } from 'node:module';
import { loadavg } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import type { Readable } from 'node:stream';
import { pathToFileURL } from 'node:url';
import {
  createFetcher,
  startServer,
} from '@workflow/world-testing/dist/src/util.mjs';
import { Redis } from 'ioredis';
import { expect, inject, test } from 'vitest';
import * as queueScripts from '../src/lua/queue.js';
import * as streamScripts from '../src/lua/streams.js';
import type { LuaScript } from '../src/redis.js';
import { uniquePrefix } from '../test/helpers.js';

/**
 * End-to-end throughput and latency: real workflows through the upstream
 * test server, the same server the conformance suite uses. Each scenario
 * starts `BENCH_RUNS` runs at once and waits for all to complete; latency is
 * the run record's `completedAt - createdAt` (the server's own clock), so
 * the polling here does not add to it.
 *
 *   BENCH_RUNS=200 BENCH_WORLDS=redis,local pnpm bench
 *
 * `BENCH_DIAGNOSTICS=1` runs the Redis World with a diagnostics sink that
 * only keeps each series' peak, to compare the same workload with
 * diagnostics off and on; the peaks are saved with the results.
 *
 * `BENCH_MAX_INLINE_STEPS=0` makes the SDK send every step of a fan-out as
 * a queue message instead of running some inline (its default is 3).
 *
 * `BENCH_FANOUT=1` adds a World-level comparison of fan-out publishing:
 * the SDK's own `queueMessages` sends 1, 3, 16 and 64 step-shaped messages
 * (64 as four parallel calls of 16, as the SDK splits a step dispatch)
 * while this process consumes them, then measures delivery latency of
 * `BENCH_FANOUT_PROBES` single sends while 64-wide fan-outs keep the
 * worker busy. `BENCH_QUEUE_BATCH=0` hides the World's `queueBatch` from
 * the SDK, in both tests, to compare against concurrent `queue` calls.
 *
 * This World implements `events.createBatch` but neither `queueBatch` nor
 * `events.subscribe`: both were measured end to end with
 * `BENCH_FANOUT_SERVER=1` and withheld (see the README's performance
 * notes). `BENCH_FANOUT_SERVER=1` with `BENCH_AB_METHOD=createBatch`
 * compares servers without and with the World's `events.createBatch`;
 * `BENCH_AB_METHOD=queueBatch` and `BENCH_AB_METHOD=subscribe` repeat the
 * withheld comparisons on a build that offers the method (both sides of a
 * `subscribe` A/B keep `events.createBatch`).
 */

const RUNS = Number(process.env.BENCH_RUNS ?? 200);
const WORLDS = (process.env.BENCH_WORLDS ?? 'redis,local').split(',');
const ONLY = process.env.BENCH_SCENARIOS?.split(',');
const INVOKE_CONCURRENCY = 32;
const SERIAL_SAMPLES = Number(process.env.BENCH_SERIAL_SAMPLES ?? 10);
const PROCESSES = Number(process.env.BENCH_PROCESSES ?? 1);
const DIAGNOSTICS = process.env.BENCH_DIAGNOSTICS === '1';
const MAX_INLINE_STEPS = process.env.BENCH_MAX_INLINE_STEPS;
const FANOUT = process.env.BENCH_FANOUT === '1';
const FANOUT_ROUNDS = Number(process.env.BENCH_FANOUT_ROUNDS ?? 200);
const FANOUT_PROBES = Number(process.env.BENCH_FANOUT_PROBES ?? 1000);
const QUEUE_BATCH = process.env.BENCH_QUEUE_BATCH !== '0';

interface Scenario {
  name: string;
  file: string;
  workflow: string;
  args: unknown[];
  steps: number;
}

const SCENARIOS: Scenario[] = [
  {
    name: '1 step',
    file: 'workflows/addition.ts',
    workflow: 'addition',
    args: [1, 2],
    steps: 1,
  },
  {
    name: '3 sequential steps',
    file: 'workflows/addition.ts',
    workflow: 'addTenWorkflow',
    args: [1],
    steps: 3,
  },
  {
    name: '2 parallel steps',
    file: 'workflows/inline-execution.ts',
    workflow: 'parallelStepsWorkflow',
    args: [],
    steps: 2,
  },
  {
    name: '3 fan-outs of 5 steps',
    file: 'workflows/inline-execution.ts',
    workflow: 'threeBatchesOfFiveWorkflow',
    args: [],
    steps: 15,
  },
  {
    name: '15 sequential steps',
    file: 'workflows/event-limit.ts',
    workflow: 'runawayWorkflow',
    args: [],
    steps: 15,
  },
].filter((s) => !ONLY || ONLY.includes(s.name));

interface Result {
  world: string;
  scenario: string;
  runs: number;
  steps: number;
  wallMs: number;
  runsPerSec: number;
  stepsPerSec: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
  failed: number;
  /** Redis commands processed per run, every client together. */
  commandsPerRun?: number;
  /** Redis CPU (user + sys) as a share of the scenario's wall time. */
  redisCpuPct?: number;
  /** Redis time per command (top ones): calls and µs per run. */
  redisTime?: Record<string, string>;
  /** App processes sharing the World. */
  processes?: number;
  /** Client round-trips of one unloaded run, by command. */
  roundTrips?: Record<string, number>;
  /** The runs, in the order they were started. */
  runIds?: string[];
}

/** `INFO commandstats` as `cmd: calls, total µs`, most time first. */
function commandTime(info: string): Record<string, string> {
  const rows = [...info.matchAll(/^cmdstat_([^:]+):calls=(\d+),usec=(\d+)/gm)]
    .map(([, name, calls, usec]) => ({
      name: name!,
      calls: Number(calls),
      usec: Number(usec),
    }))
    .sort((a, b) => b.usec - a.usec)
    .slice(0, 12);
  return Object.fromEntries(
    rows.map((r) => [
      r.name,
      `${r.calls} calls, ${r.usec} µs, ${(r.usec / r.calls).toFixed(1)} µs/call`,
    ])
  );
}

async function redisCounters(redis: Redis) {
  const info = await redis.info();
  const field = (name: string) =>
    Number(new RegExp(`^${name}:([\\d.]+)`, 'm').exec(info)?.[1] ?? 0);
  return {
    commands: field('total_commands_processed'),
    cpuMs: (field('used_cpu_user') + field('used_cpu_sys')) * 1000,
    at: Date.now(),
  };
}

const results: Result[] = [];

/**
 * A world module that wraps `world` (a path the test server loads) without
 * `queueBatch`, so the SDK publishes a fan-out as concurrent `queue` calls.
 */
async function singleSendWorld(world: string): Promise<string> {
  const built = pathToFileURL(resolve(world)).href;
  const file = resolve(`.bench/single-send-world-${Date.now()}.mjs`);
  await mkdir('.bench', { recursive: true });
  await writeFile(
    file,
    `import { createWorld as create } from ${JSON.stringify(built)};
export * from ${JSON.stringify(built)};
export function createWorld(options) {
  const { queueBatch: _, ...world } = create(options);
  return world;
}
export default createWorld;
`
  );
  return file;
}

/** Per diagnostics series, its peak value, from every server process. */
const diagnosticPeaks: Record<string, number> = {};

/**
 * A world module that wraps the built World with a sink keeping each
 * series' peak in `out` (rewritten on each batch). The test server loads
 * it by path, as it loads `./dist/index.js`.
 */
async function diagnosticsWorld(out: string): Promise<string> {
  const built = pathToFileURL(resolve('dist/index.js')).href;
  const file = resolve(`.bench/diagnostics-world-${Date.now()}.mjs`);
  await mkdir('.bench', { recursive: true });
  await writeFile(
    file,
    `import { writeFileSync } from 'node:fs';
import { createWorld as create } from ${JSON.stringify(built)};
export * from ${JSON.stringify(built)};
const peaks = {};
export function createWorld(options = {}) {
  return create({
    ...options,
    diagnostics: {
      flushIntervalMs: 1000,
      sampleIntervalMs: 5000,
      sink(batch) {
        for (const s of batch) {
          const key = s.name + JSON.stringify(s.labels);
          const value = s.kind === 'timing' ? s.max : s.value;
          peaks[key] = Math.max(peaks[key] ?? 0, value);
        }
        writeFileSync(${JSON.stringify(out)} + '.' + process.pid, JSON.stringify(peaks));
      },
    },
  });
}
export default createWorld;
`
  );
  return file;
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return Number.NaN;
  const i = Math.min(
    sorted.length - 1,
    Math.ceil((p / 100) * sorted.length) - 1
  );
  return sorted[Math.max(0, i)]!;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function runScenario(
  world: string,
  server: ReturnType<typeof createFetcher>,
  scenario: Scenario,
  count = RUNS,
  starters: ReturnType<typeof createFetcher>[] = [server]
): Promise<Result> {
  // At most INVOKE_CONCURRENCY starts in flight: a burst of hundreds of new
  // connections overflows the listen backlog (ECONNRESET) on macOS.
  const runIds: string[] = [];
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(INVOKE_CONCURRENCY, count) }, async () => {
      while (next < count) {
        const starter = starters[next % starters.length]!;
        next++;
        // The fetcher types each file's workflows; scenarios are data here.
        const { runId } = await starter.invoke(
          scenario.file as never,
          scenario.workflow as never,
          scenario.args as never
        );
        runIds.push(runId);
      }
    })
  );
  const pending = new Set(runIds);
  const done = new Map<
    string,
    { latency: number; status: string; createdAt: number; completedAt: number }
  >();
  const deadline = Date.now() + 10 * 60_000;
  while (pending.size > 0) {
    if (Date.now() > deadline)
      throw new Error(`${pending.size} runs did not finish`);
    // One run at a time is polled often: its latency comes from the run
    // record, so this only shortens the wait.
    await sleep(count === 1 ? 20 : 250);
    const ids = [...pending];
    for (let i = 0; i < ids.length; i += 25) {
      await Promise.all(
        ids.slice(i, i + 25).map(async (id) => {
          const run = await server.getRun(id);
          if (
            run.status === 'completed' ||
            run.status === 'failed' ||
            run.status === 'cancelled'
          ) {
            const createdAt = run.createdAt.getTime();
            const completedAt = (run.completedAt ?? new Date()).getTime();
            done.set(id, {
              latency: completedAt - createdAt,
              status: run.status,
              createdAt,
              completedAt,
            });
            pending.delete(id);
          }
        })
      );
    }
  }
  const rows = [...done.values()];
  const latencies = rows.map((r) => r.latency).sort((a, b) => a - b);
  const wallMs =
    Math.max(...rows.map((r) => r.completedAt)) -
    Math.min(...rows.map((r) => r.createdAt));
  return {
    world,
    scenario: scenario.name,
    runs: count,
    steps: scenario.steps,
    wallMs,
    runsPerSec: Math.round((count / wallMs) * 1000 * 10) / 10,
    stepsPerSec:
      Math.round(((count * scenario.steps) / wallMs) * 1000 * 10) / 10,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    max: latencies.at(-1)!,
    failed: rows.filter((r) => r.status !== 'completed').length,
    runIds,
  };
}

const SCRIPT_NAMES = new Map(
  (
    [
      ...Object.values(queueScripts),
      ...Object.values(streamScripts),
    ] as unknown[]
  )
    .filter(
      (v): v is LuaScript => typeof v === 'object' && v !== null && 'sha' in v
    )
    .map((v) => [v.sha, v.name])
);

/** What one client command is, with scripts named. */
function commandLabel(args: string[]): string {
  const [command, sha, , , request] = args;
  const name = command?.toLowerCase();
  if (name !== 'evalsha' && name !== 'eval') return name ?? '?';
  const known = SCRIPT_NAMES.get(sha ?? '');
  if (known) return known;
  const eventType = /"eventType":"([a-z_]+)"/.exec(request ?? '')?.[1];
  return eventType
    ? `events.create ${eventType}`
    : `script ${sha?.slice(0, 8)}`;
}

/**
 * Client round-trips (commands sent by clients, not the ones scripts run)
 * per command over `windowMs`, as MONITOR sees them.
 */
async function countRoundTrips(
  url: string,
  windowMs: number,
  during: () => Promise<unknown>
): Promise<Map<string, number>> {
  const redis = new Redis(url);
  const monitor = await redis.monitor();
  const counts = new Map<string, number>();
  monitor.on('monitor', (_time: string, args: string[], source: string) => {
    if (source === 'lua') return;
    const label = commandLabel(args);
    counts.set(label, (counts.get(label) ?? 0) + 1);
  });
  await Promise.all([during(), sleep(windowMs)]);
  monitor.disconnect();
  redis.disconnect();
  return counts;
}

/** Round-trips one run of `scenario` costs, less an idle window's. */
async function roundTripsPerRun(
  server: ReturnType<typeof createFetcher>,
  scenario: Scenario
): Promise<Record<string, number>> {
  const url = inject('redisUrl');
  const windowMs = 2_000;
  const idle = await countRoundTrips(url, windowMs, async () => {});
  const busy = await countRoundTrips(url, windowMs, () =>
    server.invoke(
      scenario.file as never,
      scenario.workflow as never,
      scenario.args as never
    )
  );
  const out: Record<string, number> = {};
  let total = 0;
  for (const [label, n] of busy) {
    const net = n - (idle.get(label) ?? 0);
    if (net > 0) {
      out[label] = net;
      total += net;
    }
  }
  return { total, ...out };
}

for (const world of WORLDS) {
  test(`throughput: ${world} world`, { timeout: 60 * 60_000 }, async () => {
    const peaksFile = resolve(`.bench/diagnostics-peaks-${Date.now()}`);
    const redisWorld = DIAGNOSTICS
      ? await diagnosticsWorld(peaksFile)
      : './dist/index.js';
    const target =
      world !== 'redis'
        ? world
        : QUEUE_BATCH
          ? redisWorld
          : await singleSendWorld(redisWorld);
    // Every process shares one prefix: any of them may deliver any message.
    const prefix = uniquePrefix('bench');
    const servers = await Promise.all(
      Array.from({ length: world === 'redis' ? PROCESSES : 1 }, () =>
        startServer({
          world: target,
          env: {
            WORKFLOW_REDIS_KEY_PREFIX: prefix,
            ...(MAX_INLINE_STEPS !== undefined && {
              WORKFLOW_MAX_INLINE_STEPS: MAX_INLINE_STEPS,
            }),
          },
        }).then(createFetcher)
      )
    );
    const server = servers[0]!;
    // Warm-up: first-run module loading and script loading are not measured.
    await runScenario(world, server, { ...SCENARIOS[0]!, name: 'warm-up' }, 20);
    // Unloaded latency: one run at a time, so queueing behind other runs is
    // out of it and what remains is the fixed cost per run and per step.
    for (const scenario of SCENARIOS) {
      const samples: number[] = [];
      for (let i = 0; i < SERIAL_SAMPLES; i++) {
        samples.push((await runScenario(world, server, scenario, 1)).p50);
      }
      samples.sort((a, b) => a - b);
      const result: Result = {
        world,
        scenario: `${scenario.name}, serial`,
        runs: SERIAL_SAMPLES,
        steps: scenario.steps,
        wallMs: Number.NaN,
        runsPerSec: Number.NaN,
        stepsPerSec: Number.NaN,
        p50: percentile(samples, 50),
        p95: percentile(samples, 95),
        p99: percentile(samples, 99),
        max: samples.at(-1)!,
        failed: 0,
      };
      if (world === 'redis' && servers.length === 1) {
        result.roundTrips = await roundTripsPerRun(server, scenario);
      }
      results.push(result);
      console.log(JSON.stringify(result));
    }
    const redis = new Redis(inject('redisUrl'));
    for (const scenario of SCENARIOS) {
      await redis.config('RESETSTAT');
      const before = await redisCounters(redis);
      const result = await runScenario(world, server, scenario, RUNS, servers);
      result.processes = servers.length;
      const after = await redisCounters(redis);
      result.redisTime = commandTime(await redis.info('commandstats'));
      result.commandsPerRun = Math.round(
        (after.commands - before.commands) / result.runs
      );
      result.redisCpuPct = Math.round(
        ((after.cpuMs - before.cpuMs) / (after.at - before.at)) * 100
      );
      results.push(result);
      console.log(JSON.stringify(result));
      expect(result.failed).toBe(0);
    }
    redis.disconnect();
    if (world === 'redis' && DIAGNOSTICS) {
      // One file per server process: the sink flushes once a second.
      await sleep(1_500);
      const name = basename(peaksFile);
      for (const file of await readdir('.bench')) {
        if (!file.startsWith(`${name}.`)) continue;
        const peaks = JSON.parse(
          await readFile(`.bench/${file}`, 'utf8')
        ) as Record<string, number>;
        for (const [key, value] of Object.entries(peaks)) {
          diagnosticPeaks[key] = Math.max(diagnosticPeaks[key] ?? 0, value);
        }
      }
    }
  });
}

interface FanoutResult {
  scenario: string;
  /** `queueBatch` when the World offers it, else concurrent `queue` calls. */
  send: string;
  messages: number;
  /** Time for the SDK's publish call(s) of one fan-out to settle, in ms. */
  publishP50?: number;
  publishP95?: number;
  /** Publish start to the first handler starting (time to first step). */
  firstP50?: number;
  /** Publish start to the last handler starting (full fan-out latency). */
  completeP50?: number;
  completeP95?: number;
  /** Message creation to its handler starting, in ms. */
  deliveryP50?: number;
  deliveryP95?: number;
  deliveryP99?: number;
  /** Redis commands, every client together, per message. */
  commandsPerMessage?: number;
  /** Redis CPU (user + sys) per message, in µs. */
  redisCpuUsPerMessage?: number;
}

const fanoutResults: FanoutResult[] = [];

/** The installed SDK's `queueMessages`, as its runtime publishes a fan-out. */
async function sdkQueueMessages(): Promise<
  (
    world: unknown,
    queueName: string,
    messages: { message: unknown; opts?: unknown }[]
  ) => Promise<void>
> {
  const workflow = realpathSync(resolve('node_modules/workflow'));
  const helpers = createRequire(join(workflow, 'package.json')).resolve(
    '@workflow/core/runtime/helpers'
  );
  return (await import(pathToFileURL(helpers).href)).queueMessages;
}

const round = (n: number) => Math.round(n * 100) / 100;
const sorted = (values: number[]) => [...values].sort((a, b) => a - b);

test.runIf(FANOUT && WORLDS.includes('redis'))(
  'queue fan-out: redis world',
  { timeout: 30 * 60_000 },
  async () => {
    const queueMessages = await sdkQueueMessages();
    const built = await import(pathToFileURL(resolve('dist/index.js')).href);
    const world = built.createWorld({
      url: inject('redisUrl'),
      keyPrefix: uniquePrefix('fanout'),
    });
    // Without `queueBatch` the SDK falls back to concurrent `queue` calls.
    const sdkWorld = QUEUE_BATCH ? world : { ...world, queueBatch: undefined };
    const send =
      typeof sdkWorld.queueBatch === 'function' ? 'queueBatch' : 'queue';
    const queueName = '__wkf_workflow_bench';
    const probeLatencies: number[] = [];
    let sent = 0;
    let deliveries = 0;
    let firstAt: number | undefined;
    let lastAt = 0;
    let waiter: (() => void) | undefined;
    world.registerHandler(
      '__wkf_workflow_',
      world.createQueueHandler(
        '__wkf_workflow_',
        async (message: { kind: string }, meta: { createdAt?: Date }) => {
          const now = performance.now();
          if (message.kind === 'probe') {
            probeLatencies.push(
              Date.now() - (meta.createdAt?.getTime() ?? Date.now())
            );
          } else {
            firstAt ??= now;
            lastAt = now;
          }
          if (++deliveries >= sent) waiter?.();
        }
      )
    );
    await world.start();
    const redis = new Redis(inject('redisUrl'));
    const info = await redis.info('server');
    const version = /^redis_version:(\S+)/m.exec(info)?.[1];

    /** Waits until every message sent so far was delivered. */
    const drained = () =>
      new Promise<void>((done, fail) => {
        if (deliveries >= sent) return done();
        const timer = setTimeout(
          () => fail(new Error('not delivered')),
          60_000
        );
        waiter = () => {
          clearTimeout(timer);
          waiter = undefined;
          done();
        };
      });

    /**
     * One fan-out of `width` step-shaped messages, split as the SDK splits
     * a step dispatch, to its last delivery. Replies its timings.
     */
    const fanout = async (width: number) => {
      const runId = `wrun_${uniquePrefix('r').slice(-26).toUpperCase()}`;
      const messages = Array.from({ length: width }, (_, i) => ({
        message: {
          kind: 'fanout',
          runId,
          stepId: `step_${i}`,
          stepName: 'step//./workflows/bench//add',
          traceCarrier: {},
          requestedAt: new Date(),
          runContext: { workflowName: 'bench', deploymentId: 'redis' },
        },
        opts: {
          idempotencyKey: `${runId}:step_${i}`,
          retentionSeconds: 3600,
        },
      }));
      firstAt = undefined;
      sent += width;
      const started = performance.now();
      const calls: Promise<void>[] = [];
      for (let i = 0; i < width; i += 16) {
        calls.push(
          queueMessages(sdkWorld, queueName, messages.slice(i, i + 16))
        );
      }
      await Promise.all(calls);
      const published = performance.now();
      await drained();
      return {
        publish: published - started,
        first: (firstAt ?? lastAt) - started,
        complete: lastAt - started,
      };
    };

    for (const width of [1, 3, 16, 64]) {
      for (let i = 0; i < 20; i++) await fanout(width);
      await redis.config('RESETSTAT');
      const before = await redisCounters(redis);
      const rounds = [];
      for (let i = 0; i < FANOUT_ROUNDS; i++) rounds.push(await fanout(width));
      const after = await redisCounters(redis);
      const publish = sorted(rounds.map((r) => r.publish));
      const first = sorted(rounds.map((r) => r.first));
      const complete = sorted(rounds.map((r) => r.complete));
      const messages = width * FANOUT_ROUNDS;
      const result: FanoutResult = {
        scenario: `fan-out of ${width}`,
        send,
        messages,
        publishP50: round(percentile(publish, 50)),
        publishP95: round(percentile(publish, 95)),
        firstP50: round(percentile(first, 50)),
        completeP50: round(percentile(complete, 50)),
        completeP95: round(percentile(complete, 95)),
        // Less this process's own INFO and RESETSTAT calls.
        commandsPerMessage: round(
          (after.commands - before.commands - 2) / messages
        ),
        redisCpuUsPerMessage: round(
          ((after.cpuMs - before.cpuMs) * 1000) / messages
        ),
      };
      fanoutResults.push(result);
      console.log(JSON.stringify({ redis: version, ...result }));
    }

    // Claim latency on a busy worker: single sends every 10 ms while
    // 64-wide fan-outs, each sent once the last one was delivered, keep
    // this process's consumer busy without building a backlog.
    let busy = true;
    const load = (async () => {
      while (busy) await fanout(64);
    })();
    const probes = FANOUT_PROBES;
    for (let i = 0; i < probes; i++) {
      sent++;
      await world.queue(queueName, { kind: 'probe' });
      await sleep(10);
    }
    busy = false;
    await load;
    await drained();
    const probe = sorted(probeLatencies);
    const result: FanoutResult = {
      scenario: 'single sends, busy worker',
      send,
      messages: probes,
      deliveryP50: percentile(probe, 50),
      deliveryP95: percentile(probe, 95),
      deliveryP99: percentile(probe, 99),
    };
    fanoutResults.push(result);
    console.log(JSON.stringify({ redis: version, ...result }));
    redis.disconnect();
    await world.close();
  }
);

/**
 * `BENCH_FANOUT_SERVER=1`: an end-to-end A/B of one optional World method,
 * `BENCH_AB_METHOD` (`queueBatch`, the default, `createBatch` or
 * `subscribe`, the live feed `events.subscribe`; both sides of a
 * `subscribe` A/B keep `events.createBatch`).
 * `bench/fanout/workflows/fanout.ts` is built with the SDK's `wf build` into
 * `.bench/fanout-server/`, next to a copy of `@workflow/world-testing`'s
 * server, so each workload runs through the real runtime at its defaults.
 * `BENCH_AB_WORKLOADS` picks them (all by default): `none` (no step), `1`
 * (one step), `seq10` (ten sequential steps), `15` (three fan-outs of five)
 * and `wide` (one fan-out of 64).
 *
 * - A pair is two fresh server processes on one Redis, under their own
 *   prefixes: A without the method, B with it. `BENCH_AB_PAIRS` pairs (4)
 *   run one after another, each stopped and the database flushed before the
 *   next; even pairs start A first, odd pairs start B first.
 * - Between them run as many A/A pairs (`BENCH_AB_NULL=0` skips them): the
 *   same, but B is a second server without the method. A difference there
 *   is what two identical servers differ by.
 * - In a pair, serial runs alternate A B B A run by run (B A A B in a pair
 *   that started B first); blocks of runs started together alternate the
 *   same way block by block. `BENCH_AB_SERIAL` and `BENCH_AB_BLOCKS` are
 *   totals per mode across the pairs.
 * - Serial latency is the run record's `completedAt - createdAt`
 *   (`serial_ms`, whole ms). Every server also loads a wrapper of the World
 *   that times each run in its own process, from its `run_created` write to
 *   its terminal write, with `performance.now()` (`serial_server_ms`), and
 *   counts the run's `events.create` and `events.createBatch` calls, the
 *   `events.subscribe` subscriptions opened on it and how many of them
 *   ended through `onError`.
 *
 * The run stops before measuring if A offers the method or B does not, so
 * it never compares a build to itself. Every sample is appended to
 * `BENCH_AB_OUT` as one JSON line.
 */
const AB = process.env.BENCH_FANOUT_SERVER === '1';
const AB_METHOD = process.env.BENCH_AB_METHOD ?? 'queueBatch';
const AB_OUT = process.env.BENCH_AB_OUT ?? resolve('.bench/fanout-ab.jsonl');
const AB_WORKLOADS = (
  process.env.BENCH_AB_WORKLOADS ?? 'none,1,seq10,15,wide'
).split(',');
const AB_METRICS = (process.env.BENCH_AB_METRICS ?? 'serial,throughput').split(
  ','
);
const AB_PAIRS = Number(process.env.BENCH_AB_PAIRS ?? 4);
const AB_NULL = process.env.BENCH_AB_NULL !== '0';
const AB_WARMUP = Number(process.env.BENCH_AB_WARMUP ?? 30);
const AB_SERIAL = Number(process.env.BENCH_AB_SERIAL ?? 400);
const AB_BLOCKS = Number(process.env.BENCH_AB_BLOCKS ?? 20);
const AB_BLOCK_RUNS = Number(process.env.BENCH_AB_BLOCK_RUNS ?? 200);

const AB_METHODS = ['queueBatch', 'createBatch', 'subscribe'];
if (AB && !AB_METHODS.includes(AB_METHOD)) {
  throw new Error(`BENCH_AB_METHOD must be one of ${AB_METHODS.join(', ')}`);
}

const AB_FILE = 'workflows/fanout.ts';
const AB_SCENARIOS: Record<string, Scenario> = {
  none: {
    name: 'no step',
    file: AB_FILE,
    workflow: 'noStepWorkflow',
    args: [],
    steps: 0,
  },
  '1': {
    name: '1 step',
    file: AB_FILE,
    workflow: 'addition',
    args: [1, 2],
    steps: 1,
  },
  seq10: {
    name: '10 sequential steps',
    file: AB_FILE,
    workflow: 'tenSequentialWorkflow',
    args: [],
    steps: 10,
  },
  '15': {
    name: '3 fan-outs of 5',
    file: AB_FILE,
    workflow: 'threeBatchesOfFiveWorkflow',
    args: [],
    steps: 15,
  },
  wide: {
    name: 'fan-out of 64',
    file: AB_FILE,
    workflow: 'wideFanOutWorkflow',
    args: [],
    steps: 64,
  },
};

/**
 * Builds the bench server: the bench workflows compiled by `wf build`,
 * served by a copy of `@workflow/world-testing`'s server code. Rebuilt when
 * the workflows changed. Replies the copy's `util.mjs` and its server path.
 */
async function fanoutServer(): Promise<{
  testing: { createFetcher: typeof createFetcher };
  serverPath: string;
}> {
  const dir = resolve('.bench/fanout-server');
  const util = join(dir, 'dist/src/util.mjs');
  const source = await readFile(resolve('bench/fanout/workflows/fanout.ts'));
  const stamp = join(dir, 'workflows.stamp');
  const built = existsSync(stamp) ? await readFile(stamp) : undefined;
  if (
    !existsSync(join(dir, 'dist/.well-known/workflow/v1/flow.mjs')) ||
    !built?.equals(source)
  ) {
    const testing = realpathSync(
      resolve('node_modules/@workflow/world-testing')
    );
    await rm(dir, { recursive: true, force: true });
    await mkdir(join(dir, 'workflows'), { recursive: true });
    await cp(resolve('bench/fanout/workflows'), join(dir, 'workflows'), {
      recursive: true,
    });
    await cp(join(testing, 'dist/src'), join(dir, 'dist/src'), {
      recursive: true,
    });
    await writeFile(
      join(dir, 'package.json'),
      '{ "private": true, "type": "module" }\n'
    );
    // The server's own dependencies, as its package resolves them.
    await symlink(dirname(dirname(testing)), join(dir, 'node_modules'));
    execFileSync(resolve('node_modules/.bin/wf'), ['build'], {
      cwd: dir,
      stdio: 'inherit',
    });
    const out = join(dir, '.well-known/workflow/v1');
    for (const file of [
      'flow.mjs',
      'webhook.mjs',
      '__step_registrations.mjs',
      'manifest.json',
    ]) {
      await cp(
        join(out, file),
        join(dir, 'dist/.well-known/workflow/v1', file)
      );
    }
    await writeFile(stamp, source);
  }
  return {
    testing: await import(pathToFileURL(util).href),
    serverPath: join(dir, 'dist/src/server.mjs'),
  };
}

/**
 * A world module wrapping the built World for one side of the A/B: `strip`
 * hides the method from the SDK. In every mode it times each run in the
 * server's own process and counts its event writes, appending one JSON line
 * per finished run to `BENCH_AB_STATS_FILE` (every 250 ms, off the run's
 * path).
 */
async function abWorld(options: { strip?: string }): Promise<string> {
  const built = pathToFileURL(resolve('dist/index.js')).href;
  const file = resolve(
    `.bench/ab-world-${options.strip ? `no-${options.strip}` : 'built'}-${Date.now()}.mjs`
  );
  await mkdir('.bench', { recursive: true });
  await writeFile(
    file,
    `import { appendFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { createWorld as create } from ${JSON.stringify(built)};
export * from ${JSON.stringify(built)};
const STRIP = ${JSON.stringify(options.strip ?? null)};
const OUT = process.env.BENCH_AB_STATS_FILE;
const lines = [];
if (OUT) {
  setInterval(() => {
    if (lines.length > 0) appendFile(OUT, lines.splice(0).join('')).catch(() => {});
  }, 250).unref();
}
const runs = new Map();
const of = (runId) => {
  let r = runs.get(runId);
  if (!r) runs.set(runId, (r = { creates: 0, batches: 0, batchEvents: 0, sizes: [], subscriptions: 0, feedErrors: 0 }));
  return r;
};
const TERMINAL = new Set(['run_completed', 'run_failed', 'run_cancelled']);
export function createWorld(options) {
  const world = create(options);
  const single = world.events.create;
  const batch = STRIP === 'createBatch' ? undefined : world.events.createBatch;
  const events = { ...world.events };
  delete events.createBatch;
  events.create = async (runId, data, params) => {
    const startedAt = performance.now();
    const result = await single(runId, data, params);
    const id = runId || result?.run?.runId || result?.event?.runId;
    if (id) {
      const r = of(id);
      r.creates++;
      if (data.eventType === 'run_created') r.startedAt = startedAt;
      if (TERMINAL.has(data.eventType) && r.startedAt !== undefined) {
        const { startedAt: from, ...counts } = r;
        lines.push(JSON.stringify({ runId: id, ms: performance.now() - from, ...counts }) + '\\n');
        runs.delete(id);
      }
    }
    return result;
  };
  if (batch) {
    events.createBatch = (runId, items, params) => {
      const r = of(runId);
      r.batches++;
      r.batchEvents += items.length;
      r.sizes.push(items.length);
      return batch.call(world.events, runId, items, params);
    };
  }
  const subscribe = STRIP === 'subscribe' ? undefined : world.events.subscribe;
  delete events.subscribe;
  if (subscribe) {
    // Counted only on a run this process started and has not finished.
    events.subscribe = (runId, afterSlot, onEvent, options) => {
      const r = runs.get(runId);
      if (r) r.subscriptions++;
      return subscribe.call(world.events, runId, afterSlot, onEvent, {
        ...options,
        onError: (error) => {
          if (r) r.feedErrors++;
          options?.onError?.(error);
        },
      });
    };
  }
  const out = { ...world, events };
  if (STRIP === 'queueBatch') delete out.queueBatch;
  return out;
}
export default createWorld;
`
  );
  return file;
}

/** Whether the world module at `file` offers `method`. */
async function offers(file: string, method: string): Promise<boolean> {
  const world = (await import(pathToFileURL(file).href)).createWorld({
    url: inject('redisUrl'),
    keyPrefix: uniquePrefix('ab-probe'),
  });
  const has =
    method === 'queueBatch'
      ? typeof world.queueBatch === 'function'
      : typeof world.events[method] === 'function';
  await world.close();
  return has;
}

/** A server process of its own, with a way to stop it. */
async function spawnServer(
  testing: { createFetcher: typeof createFetcher },
  serverPath: string,
  world: string,
  env: Record<string, string>,
  log: string
): Promise<{
  fetcher: ReturnType<typeof createFetcher>;
  stop(): Promise<void>;
}> {
  const out = openSync(log, 'a');
  const proc = spawn('node', [serverPath], {
    stdio: ['ignore', out, out, 'pipe'],
    env: {
      ...process.env,
      WORKFLOW_TARGET_WORLD: world,
      CONTROL_FD: '3',
      ...env,
    },
  });
  closeSync(out);
  const control = await new Promise<{ info: { port: number } }>(
    (done, fail) => {
      proc.once('exit', (code) =>
        fail(new Error(`server exited (${code}) before listening; see ${log}`))
      );
      createInterface({ input: proc.stdio[3] as Readable }).once(
        'line',
        (line) => done(JSON.parse(line))
      );
    }
  );
  return {
    fetcher: testing.createFetcher(control as never),
    async stop() {
      if (proc.exitCode !== null || proc.signalCode !== null) return;
      const exited = new Promise((done) => proc.once('exit', done));
      proc.kill();
      await Promise.race([exited, sleep(5_000)]);
    },
  };
}

/** Per finished run, what the server's wrapper recorded, by run id. */
async function serverStats(file: string): Promise<
  Map<
    string,
    {
      ms: number;
      creates: number;
      batches: number;
      batchEvents: number;
      subscriptions?: number;
      feedErrors?: number;
    }
  >
> {
  const rows = new Map();
  if (!existsSync(file)) return rows;
  for (const line of (await readFile(file, 'utf8')).split('\n')) {
    if (!line) continue;
    const row = JSON.parse(line);
    rows.set(row.runId, row);
  }
  return rows;
}

test.runIf(AB)('A/B: redis world', { timeout: 8 * 60 * 60_000 }, async () => {
  const { testing, serverPath } = await fanoutServer();
  const redis = new Redis(inject('redisUrl'));
  const version = /^redis_version:(\S+)/m.exec(await redis.info('server'))?.[1];
  const inline = MAX_INLINE_STEPS ?? 'default';
  const unknown = AB_WORKLOADS.filter((name) => !AB_SCENARIOS[name]);
  if (unknown.length > 0) {
    throw new Error(`Unknown BENCH_AB_WORKLOADS: ${unknown.join(', ')}`);
  }
  const worlds = {
    without: await abWorld({ strip: AB_METHOD }),
    with: await abWorld({}),
  };
  if (await offers(worlds.without, AB_METHOD)) {
    throw new Error(`A still offers ${AB_METHOD}`);
  }
  if (!(await offers(worlds.with, AB_METHOD))) {
    throw new Error(
      `dist has no ${AB_METHOD}: A and B would run the same code. Build a World that offers it first.`
    );
  }
  const run = Date.now();
  await mkdir(resolve('.bench/ab-stats'), { recursive: true });
  // Continues a sequence another run of this test started.
  let seq = Number(process.env.BENCH_AB_SEQ0 ?? 0);
  const record = (row: Record<string, unknown>) =>
    appendFileSync(
      AB_OUT,
      `${JSON.stringify({
        redis: version,
        method: AB_METHOD,
        inline,
        ...row,
        seq: seq++,
        at: Date.now(),
        load1: Math.round(loadavg()[0]! * 100) / 100,
      })}\n`
    );

  const cells = AB_NULL ? (['AB', 'AA'] as const) : (['AB'] as const);
  const serialPerPair = Math.ceil(AB_SERIAL / AB_PAIRS);
  const blocksPerPair = Math.ceil(AB_BLOCKS / AB_PAIRS);
  for (let pair = 0; pair < AB_PAIRS; pair++) {
    for (const cell of cells) {
      const worldOf = {
        A: worlds.without,
        B: cell === 'AB' ? worlds.with : worlds.without,
      };
      const first = pair % 2 === 0 ? 'A' : 'B';
      const second = first === 'A' ? 'B' : 'A';
      /** A B B A, or B A A B in a pair that started B. */
      const modeAt = (i: number) =>
        i % 4 === 0 || i % 4 === 3 ? first : second;
      const tag = `${version}-${run}-${cell}-${pair}`;
      const stats = {
        A: resolve(`.bench/ab-stats/${tag}-A.jsonl`),
        B: resolve(`.bench/ab-stats/${tag}-B.jsonl`),
      };
      const servers = {} as Record<
        'A' | 'B',
        Awaited<ReturnType<typeof spawnServer>>
      >;
      for (const mode of [first, second] as const) {
        servers[mode] = await spawnServer(
          testing,
          serverPath,
          worldOf[mode],
          {
            WORKFLOW_REDIS_KEY_PREFIX: uniquePrefix('ab'),
            BENCH_AB_STATS_FILE: stats[mode],
            ...(MAX_INLINE_STEPS !== undefined && {
              WORKFLOW_MAX_INLINE_STEPS: MAX_INLINE_STEPS,
            }),
          },
          resolve(`.bench/ab-stats/${tag}-${mode}.log`)
        );
      }
      const common = (mode: 'A' | 'B') => ({
        cell,
        pair,
        mode,
        world: worldOf[mode] === worlds.with ? 'with' : 'without',
        startedFirst: first,
      });
      try {
        for (const workload of AB_WORKLOADS) {
          const scenario = AB_SCENARIOS[workload]!;
          if (AB_METRICS.includes('serial')) {
            const outputs = new Map<string, string>();
            for (let i = 0; i < 2 * AB_WARMUP; i++) {
              const mode = modeAt(i);
              const r = await runScenario(
                'redis',
                servers[mode].fetcher,
                scenario,
                1
              );
              const output = JSON.stringify(
                (await servers[mode].fetcher.getRun(r.runIds![0]!)).output
              );
              outputs.set(mode, output);
            }
            if (outputs.get('A') !== outputs.get('B')) {
              throw new Error(
                `${workload}: A and B returned different outputs: ${outputs.get('A')} / ${outputs.get('B')}`
              );
            }
            const samples: { mode: 'A' | 'B'; runId: string }[] = [];
            for (let i = 0; i < 2 * serialPerPair; i++) {
              const mode = modeAt(i);
              const r = await runScenario(
                'redis',
                servers[mode].fetcher,
                scenario,
                1
              );
              samples.push({ mode, runId: r.runIds![0]! });
              record({
                workload,
                metric: 'serial_ms',
                ...common(mode),
                value: r.p50,
                runId: r.runIds![0],
                ...(r.failed > 0 && { failed: true }),
              });
            }
            // The wrappers flush every 250 ms.
            await sleep(1_000);
            const server = {
              A: await serverStats(stats.A),
              B: await serverStats(stats.B),
            };
            for (const { mode, runId } of samples) {
              const row = server[mode].get(runId);
              record({
                workload,
                metric: 'serial_server_ms',
                ...common(mode),
                value: row ? Math.round(row.ms * 1000) / 1000 : null,
                runId,
                ...(row && {
                  creates: row.creates,
                  batches: row.batches,
                  batchEvents: row.batchEvents,
                  subscriptions: row.subscriptions,
                  feedErrors: row.feedErrors,
                }),
                ...(!row && { failed: true }),
              });
            }
            if (cell === 'AB' && pair === 0) {
              for (const mode of ['A', 'B'] as const) {
                const trips = await roundTripsPerRun(
                  servers[mode].fetcher,
                  scenario
                );
                record({
                  workload,
                  metric: 'commands_per_run',
                  ...common(mode),
                  value: trips.total,
                  byCommand: trips,
                });
              }
            }
          }
          if (AB_METRICS.includes('throughput')) {
            for (let i = 0; i < 2 * blocksPerPair; i++) {
              const mode = modeAt(i);
              const before = await redisCounters(redis);
              const r = await runScenario(
                'redis',
                servers[mode].fetcher,
                scenario,
                AB_BLOCK_RUNS
              );
              const after = await redisCounters(redis);
              record({
                workload,
                metric: 'runs_per_s',
                ...common(mode),
                value: r.runsPerSec,
                // Context only: both servers' idle polling is included.
                commandsPerRun: Math.round(
                  (after.commands - before.commands) / AB_BLOCK_RUNS
                ),
                ...(r.failed > 0 && { failed: true, failedRuns: r.failed }),
              });
            }
          }
        }
      } finally {
        await servers.A?.stop();
        await servers.B?.stop();
      }
      // The next pair starts on an empty database.
      await redis.flushdb();
    }
  }
  redis.disconnect();
});

test('report', () => {
  console.table(
    results.map((r) => ({
      world: `${r.world}${(r.processes ?? 1) > 1 ? ` x${r.processes}` : ''}`,
      scenario: r.scenario,
      'runs/s': r.runsPerSec,
      'steps/s': r.stepsPerSec,
      'p50 ms': r.p50,
      'p95 ms': r.p95,
      'p99 ms': r.p99,
      'wall ms': r.wallMs,
      'cmds/run': r.commandsPerRun,
      'redis cpu %': r.redisCpuPct,
      'round-trips': r.roundTrips?.total,
    }))
  );
  for (const r of results) {
    if (r.roundTrips) console.log(r.scenario, r.roundTrips);
    if (r.redisTime) console.log(r.scenario, r.redisTime);
  }
  if (fanoutResults.length > 0) console.table(fanoutResults);
  if (DIAGNOSTICS) console.log('diagnostics peaks', diagnosticPeaks);
  return (async () => {
    await mkdir('.bench', { recursive: true });
    await writeFile(
      `.bench/workflows-${new Date().toISOString().replace(/[:.]/g, '')}.json`,
      `${JSON.stringify(
        {
          runs: RUNS,
          diagnostics: DIAGNOSTICS,
          maxInlineSteps: MAX_INLINE_STEPS,
          results,
          ...(fanoutResults.length > 0 && { fanoutResults }),
          ...(DIAGNOSTICS && { diagnosticPeaks }),
        },
        null,
        2
      )}\n`
    );
  })();
});
