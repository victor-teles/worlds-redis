import { mkdir, writeFile } from 'node:fs/promises';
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
 */

const RUNS = Number(process.env.BENCH_RUNS ?? 200);
const WORLDS = (process.env.BENCH_WORLDS ?? 'redis,local').split(',');
const ONLY = process.env.BENCH_SCENARIOS?.split(',');
const INVOKE_CONCURRENCY = 32;
const SERIAL_SAMPLES = Number(process.env.BENCH_SERIAL_SAMPLES ?? 10);
const PROCESSES = Number(process.env.BENCH_PROCESSES ?? 1);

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
    await sleep(250);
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
    const target = world === 'redis' ? './dist/index.js' : world;
    // Every process shares one prefix: any of them may deliver any message.
    const prefix = uniquePrefix('bench');
    const servers = await Promise.all(
      Array.from({ length: world === 'redis' ? PROCESSES : 1 }, () =>
        startServer({
          world: target,
          env: { WORKFLOW_REDIS_KEY_PREFIX: prefix },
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
  });
}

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
  return (async () => {
    await mkdir('.bench', { recursive: true });
    await writeFile(
      `.bench/workflows-${new Date().toISOString().replace(/[:.]/g, '')}.json`,
      `${JSON.stringify({ runs: RUNS, results }, null, 2)}\n`
    );
  })();
});
