import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { IN_BAND_SEQ_AT_RUN_CREATION } from '@workflow/world';
import {
  createFetcher,
  startServer,
} from '@workflow/world-testing/dist/src/util.mjs';
import { Redis } from 'ioredis';
import { expect, inject, test, vi } from 'vitest';
import { createWorld } from '../src/index.js';
import { newRunId, uniquePrefix } from '../test/helpers.js';
import { createOf, event } from '../test/storage-helpers.js';

/**
 * What a run costs to keep and to execute: Redis bytes and keys per run by
 * kind of key, what stays after its data is deleted, Redis CPU and commands
 * per run, and the app process's memory before, during and after.
 *
 *   BENCH_FOOTPRINT=1 pnpm bench -t footprint
 *
 * `BENCH_FOOTPRINT_RUNS` runs per scenario (200). Redis bytes are
 * `MEMORY USAGE ... SAMPLES 0` of every key under the prefix: exact for the
 * keys, without the allocator's fragmentation. Runs are awaited on their
 * terminal wake channel, not by polling, so the Redis counters hold only
 * what the app process asked for.
 *
 * `BENCH_FOOTPRINT_WORLD=local` runs the same load on the SDK's Local World
 * and reports the app process only: what the process holds whatever the
 * World. `BENCH_FOOTPRINT_REDIS_CONFIG=name=value,...` sets Redis
 * configuration first (for example `hash-max-listpack-value=1024`).
 * `BENCH_FOOTPRINT_SCENARIOS` picks scenarios by name, and
 * `BENCH_FOOTPRINT_HEAP_PROFILE=1` samples the app process's allocations
 * and reports their bytes by the package that made them.
 *
 * `BENCH_FOOTPRINT_RETENTION=on` gives the server process a deletion
 * setting no run reaches during the bench (`deleteRunAfterMs`, 30 days):
 * what the setting costs while nothing is due. Either way the report ends
 * with what full deletion keeps per run (`afterDeleteRun`) and the finish
 * script's Redis time with the finish index off and on (`finishCost`).
 */
const FOOTPRINT = process.env.BENCH_FOOTPRINT === '1';
const RUNS = Number(process.env.BENCH_FOOTPRINT_RUNS ?? 200);
const OUT = process.env.BENCH_FOOTPRINT_OUT ?? resolve('.bench/footprint.json');
const WORLD = process.env.BENCH_FOOTPRINT_WORLD ?? 'redis';
const REDIS_CONFIG = (process.env.BENCH_FOOTPRINT_REDIS_CONFIG ?? '')
  .split(',')
  .filter(Boolean)
  .map((pair) => pair.split('=') as [string, string]);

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
].filter(
  (s) =>
    !process.env.BENCH_FOOTPRINT_SCENARIOS ||
    process.env.BENCH_FOOTPRINT_SCENARIOS.split(',').includes(s.name)
);
const HEAP_PROFILE = process.env.BENCH_FOOTPRINT_HEAP_PROFILE === '1';
const RETENTION = process.env.BENCH_FOOTPRINT_RETENTION === 'on';
const DAY_MS = 24 * 60 * 60 * 1000;

type Usage = Record<string, { keys: number; bytes: number }>;

/** A key's kind: its name without the prefix and without its ids. */
function kindOf(key: string, prefix: string): string {
  const name = key.slice(prefix.length + 1);
  const perRun = /^\{[^}]+\}:([a-z-]+)/.exec(name);
  if (perRun) return `run:${perRun[1]}`;
  const stream = /^stream:\{.*\}:([a-z]+)$/.exec(name);
  if (stream) return `stream:${stream[1]}`;
  const queue = /^q:([a-z]+)/.exec(name);
  if (queue) return `q:${queue[1]}`;
  return /^[a-z-]+(:[a-z]{1,2}(?=:))?/.exec(name)?.[0] ?? name;
}

/** Bytes and keys under `prefix`, by kind of key. */
async function usageOf(redis: Redis, prefix: string): Promise<Usage> {
  const usage: Usage = {};
  let cursor = '0';
  do {
    const [next, keys] = await redis.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      2000
    );
    cursor = next;
    if (keys.length === 0) continue;
    const pipeline = redis.pipeline();
    for (const key of keys) pipeline.call('MEMORY', 'USAGE', key, 'SAMPLES', 0);
    const sizes = (await pipeline.exec()) ?? [];
    keys.forEach((key, i) => {
      const kind = kindOf(key, prefix);
      const row = usage[kind] ?? { keys: 0, bytes: 0 };
      usage[kind] = row;
      row.keys++;
      row.bytes += Number(sizes[i]?.[1] ?? 0);
    });
  } while (cursor !== '0');
  return usage;
}

/** `after - before` per run, kinds that did not change left out. */
function perRun(before: Usage, after: Usage, runs: number) {
  const out: Record<string, { keys: number; bytes: number }> = {};
  let keys = 0;
  let bytes = 0;
  for (const kind of new Set([...Object.keys(before), ...Object.keys(after)])) {
    const dk = (after[kind]?.keys ?? 0) - (before[kind]?.keys ?? 0);
    const db = (after[kind]?.bytes ?? 0) - (before[kind]?.bytes ?? 0);
    if (dk === 0 && db === 0) continue;
    out[kind] = {
      keys: Math.round((dk / runs) * 100) / 100,
      bytes: Math.round(db / runs),
    };
    keys += dk;
    bytes += db;
  }
  return {
    keysPerRun: Math.round((keys / runs) * 100) / 100,
    bytesPerRun: Math.round(bytes / runs),
    byKind: Object.fromEntries(
      Object.entries(out).sort((a, b) => b[1].bytes - a[1].bytes)
    ),
  };
}

async function redisCounters(redis: Redis) {
  const info = await redis.info();
  const field = (name: string) =>
    Number(new RegExp(`^${name}:([\\d.]+)`, 'm').exec(info)?.[1] ?? 0);
  return {
    commands: field('total_commands_processed'),
    cpuMs: (field('used_cpu_user') + field('used_cpu_sys')) * 1000,
    usedMemory: field('used_memory'),
    netIn: field('total_net_input_bytes'),
    netOut: field('total_net_output_bytes'),
  };
}

/**
 * A module the server process preloads: it writes the process's memory and
 * CPU to `out` every 200 ms, and collects garbage first whenever
 * `out + '.gc'` holds a number it has not answered yet (`gc` in the output).
 */
async function processStatsPreload(out: string): Promise<string> {
  const file = resolve(`.bench/footprint-preload-${Date.now()}.mjs`);
  await mkdir('.bench', { recursive: true });
  await writeFile(
    file,
    `import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { Session } from 'node:inspector';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
setFlagsFromString('--expose-gc');
const collect = runInNewContext('gc');
const peak = { rss: 0, heapUsed: 0 };
let gc = 0;
// Every sampled allocation, collected or not, by the package of the
// function that made it; written once \`out + '.profile'\` exists.
const session = ${JSON.stringify(HEAP_PROFILE)} ? new Session() : undefined;
session?.connect();
session?.post('HeapProfiler.startSampling', {
  samplingInterval: 32768,
  includeObjectsCollectedByMajorGC: true,
  includeObjectsCollectedByMinorGC: true,
});
const packageOf = (url) => {
  if (!url) return '(native)';
  if (url.startsWith('node:')) return 'node';
  if (url.includes(${JSON.stringify(resolve('dist'))})) return 'better-world-redis';
  const pnpm = /node_modules[/][.]pnpm[/]((?:@[^+/]+[+])?[^@/]+)@/.exec(url);
  if (pnpm) return pnpm[1].replace('+', '/');
  const plain = /node_modules[/]((?:@[^/]+[/])?[^/]+)/.exec(url);
  return plain ? plain[1] : '(app)';
};
let profiled = false;
const profile = () => {
  if (!session || profiled || !existsSync(${JSON.stringify(`${out}.profile`)})) return;
  profiled = true;
  session.post('HeapProfiler.stopSampling', (error, result) => {
    const bytes = {};
    const walk = (node) => {
      const name = packageOf(node.callFrame.url);
      bytes[name] = (bytes[name] ?? 0) + node.selfSize;
      for (const child of node.children) walk(child);
    };
    if (result) walk(result.profile.head);
    writeFileSync(${JSON.stringify(`${out}.profile.json`)}, JSON.stringify(error ? { error: String(error) } : bytes));
  });
};
setInterval(() => {
  profile();
  let asked = 0;
  try { asked = Number(readFileSync(${JSON.stringify(`${out}.gc`)}, 'utf8')); } catch {}
  if (asked > gc) { collect(); collect(); gc = asked; }
  const m = process.memoryUsage();
  peak.rss = Math.max(peak.rss, m.rss);
  peak.heapUsed = Math.max(peak.heapUsed, m.heapUsed);
  const c = process.cpuUsage();
  writeFileSync(${JSON.stringify(out)}, JSON.stringify({
    gc, rss: m.rss, heapUsed: m.heapUsed, external: m.external, arrayBuffers: m.arrayBuffers,
    peakRss: peak.rss, peakHeapUsed: peak.heapUsed, cpuMs: (c.user + c.system) / 1000,
  }));
}, 200).unref();
`
  );
  return file;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const mib = (bytes: number) => Math.round((bytes / 1024 / 1024) * 10) / 10;

type Server = ReturnType<typeof createFetcher>;

/**
 * Starts `count` runs and waits for all to complete. `finished` holds the
 * runs whose terminal wake was heard (Redis World); the others are polled.
 */
async function runAll(
  server: Server,
  scenario: Scenario,
  count: number,
  finished?: Set<string>
): Promise<string[]> {
  const runIds: string[] = [];
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(32, count) }, async () => {
      while (next < count) {
        next++;
        const { runId } = await server.invoke(
          scenario.file as never,
          scenario.workflow as never,
          scenario.args as never
        );
        runIds.push(runId);
      }
    })
  );
  const deadline = Date.now() + 10 * 60_000;
  if (finished) {
    // No command is sent while the runs are in flight.
    let quietSince = Date.now();
    let seen = -1;
    for (;;) {
      const left = runIds.filter((id) => !finished.has(id)).length;
      if (left === 0) break;
      if (left !== seen) {
        seen = left;
        quietSince = Date.now();
      }
      // A wake that was missed: fall back to polling what is left.
      if (Date.now() - quietSince > 15_000) break;
      await sleep(50);
    }
  }
  const pending = new Set(runIds.filter((id) => !finished?.has(id)));
  while (pending.size > 0) {
    if (Date.now() > deadline)
      throw new Error(`${pending.size} runs did not finish`);
    await sleep(200);
    const ids = [...pending];
    for (let i = 0; i < ids.length; i += 25) {
      await Promise.all(
        ids.slice(i, i + 25).map(async (id) => {
          const run = await server.getRun(id);
          if (run.status === 'completed') pending.delete(id);
          else if (run.status === 'failed' || run.status === 'cancelled')
            throw new Error(`run ${id} ${run.status}`);
        })
      );
    }
  }
  return runIds;
}

/**
 * Every run on the prefix deleted whole by a process with
 * `deleteRunAfterMs`, its clock a day ahead: what stays per run.
 */
async function deleteWhole(redis: Redis, url: string, prefix: string) {
  const offset = 2 * DAY_MS;
  const realNow = Date.now.bind(Date);
  const clock = vi
    .spyOn(Date, 'now')
    .mockImplementation(() => realNow() + offset);
  const world = createWorld({
    url,
    keyPrefix: prefix,
    skipWorkers: true,
    retention: { deleteRunAfterMs: DAY_MS },
  });
  try {
    const runs = await redis.zcard(`${prefix}:runs`);
    let deleted = 0;
    for (let turn = 0; turn < 100_000; turn++) {
      const { status, pages } = await world.runMaintenance();
      for (const page of pages) {
        if (page.task === 'deleteRuns') deleted += page.removed;
      }
      if (status === 'idle') break;
    }
    const usage = await usageOf(redis, prefix);
    const perRunKinds = Object.entries(usage).filter(([kind]) =>
      kind.startsWith('run:')
    );
    const bytes = perRunKinds.reduce((sum, [, row]) => sum + row.bytes, 0);
    const keys = perRunKinds.reduce((sum, [, row]) => sum + row.keys, 0);
    return {
      runsBefore: runs,
      runsDeleted: deleted,
      runsLeft: await redis.zcard(`${prefix}:runs`),
      keptKeysPerRun: Math.round((keys / Math.max(1, deleted)) * 100) / 100,
      keptBytesPerRun: Math.round(bytes / Math.max(1, deleted)),
      byKind: Object.fromEntries(perRunKinds),
    };
  } finally {
    await world.close();
    clock.mockRestore();
  }
}

/**
 * The finish script's Redis time (`INFO commandstats`, EVALSHA µs per
 * call) for `count` finishes with the finish index off (no process has a
 * deletion setting) and on, in alternating rounds; and the index's bytes.
 * `existsZaddUsPerFinish`: the µs of the EXISTS and ZADD commands the
 * scripts ran (commandstats counts a script's commands too), which is
 * where the index's work is, without the whole script's noise.
 */
async function finishCost(redis: Redis, url: string, count = 2000) {
  const prefix = uniquePrefix('footprint-finish');
  const world = createWorld({ url, keyPrefix: prefix, skipWorkers: true });
  const create = createOf(world);
  const specVersion = 9;
  const evalUsec = async () => {
    const stats = await redis.info('commandstats');
    const usec = (command: string) =>
      Number(
        new RegExp(`cmdstat_${command}:calls=\\d+,usec=(\\d+)`).exec(
          stats
        )?.[1] ?? 0
      );
    const row = /cmdstat_evalsha:calls=(\d+),usec=(\d+)/.exec(stats);
    return {
      calls: Number(row?.[1] ?? 0),
      usec: Number(row?.[2] ?? 0),
      indexUsec: usec('exists') + usec('zadd'),
    };
  };
  const rounds: {
    on: boolean;
    usPerFinish: number;
    existsZaddUsPerFinish: number;
  }[] = [];
  let indexBytesPerRun = 0;
  for (const on of [false, true, false, true, false, true, false, true]) {
    if (on) await redis.set(`${prefix}:retention-on`, '1');
    else await redis.del(`${prefix}:retention-on`, `${prefix}:run-finished`);
    const runIds = Array.from({ length: count }, () => newRunId());
    for (const runId of runIds) {
      await create(
        runId,
        event('run_created', {
          specVersion,
          eventData: {
            deploymentId: 'dpl_bench',
            workflowName: 'wf',
            input: [],
          },
        })
      );
      await create(runId, event('run_started', { specVersion }), {
        inBand: true,
        expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
      });
    }
    await redis.config('RESETSTAT');
    const before = await evalUsec();
    for (const runId of runIds) {
      await create(
        runId,
        event('run_completed', { specVersion, eventData: { output: [] } })
      );
    }
    const after = await evalUsec();
    rounds.push({
      on,
      usPerFinish:
        Math.round(
          ((after.usec - before.usec) / (after.calls - before.calls)) * 10
        ) / 10,
      existsZaddUsPerFinish:
        Math.round(((after.indexUsec - before.indexUsec) / count) * 100) / 100,
    });
    if (on) {
      indexBytesPerRun = Math.round(
        Number(
          await redis.call(
            'MEMORY',
            'USAGE',
            `${prefix}:run-finished`,
            'SAMPLES',
            0
          )
        ) / count
      );
    }
  }
  await world.close();
  const median = (
    on: boolean,
    field: 'usPerFinish' | 'existsZaddUsPerFinish' = 'usPerFinish'
  ) => {
    const values = rounds
      .filter((r) => r.on === on)
      .map((r) => r[field])
      .sort((a, b) => a - b);
    return values[Math.floor(values.length / 2)];
  };
  return {
    finishesPerRound: count,
    rounds,
    medianUsPerFinishOff: median(false),
    medianUsPerFinishOn: median(true),
    medianExistsZaddUsOff: median(false, 'existsZaddUsPerFinish'),
    medianExistsZaddUsOn: median(true, 'existsZaddUsPerFinish'),
    indexBytesPerRun,
  };
}

test.runIf(FOOTPRINT)(
  'footprint: what a run costs in Redis and in the app process',
  { timeout: 60 * 60_000 },
  async () => {
    const url = inject('redisUrl');
    const isRedis = WORLD === 'redis';
    const statsFile = resolve(`.bench/footprint-process-${Date.now()}.json`);
    const preload = await processStatsPreload(statsFile);
    const prefix = uniquePrefix('footprint');
    const redis = new Redis(url);
    for (const [name, value] of REDIS_CONFIG) {
      await redis.config('SET', name, value);
    }
    const server = createFetcher(
      await startServer({
        world: isRedis ? './dist/index.js' : WORLD,
        env: {
          WORKFLOW_REDIS_KEY_PREFIX: prefix,
          ...(RETENTION && {
            WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS: String(30 * DAY_MS),
          }),
          NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ''} --import ${pathToFileURL(preload).href}`,
        },
      })
    );
    type Stats = Record<string, number>;
    const processStats = async () =>
      JSON.parse(await readFile(statsFile, 'utf8')) as Stats;
    let collections = 0;
    /** The process's numbers right after a garbage collection. */
    const collected = async (): Promise<Stats> => {
      collections++;
      await writeFile(`${statsFile}.gc`, String(collections));
      for (let i = 0; i < 50; i++) {
        await sleep(200);
        const stats = await processStats().catch(() => undefined);
        if (stats?.gc === collections) return stats;
      }
      throw new Error('the server process did not collect garbage');
    };

    // Terminal wakes of this prefix's runs: `<prefix>:wake:run:{<runId>}`.
    const finished = new Set<string>();
    const subscriber = isRedis ? new Redis(url) : undefined;
    if (subscriber) {
      await subscriber.psubscribe(`${prefix}:wake:run:*`);
      subscriber.on('pmessage', (_pattern: string, channel: string) => {
        const runId = /\{([^}]+)\}$/.exec(channel)?.[1];
        if (runId) finished.add(runId);
      });
    }
    const heard = isRedis ? finished : undefined;

    const report: Record<string, unknown> = {
      world: WORLD,
      redisVersion: /redis_version:(\S+)/.exec(await redis.info('server'))?.[1],
      redisConfig: Object.fromEntries(REDIS_CONFIG),
      retention: RETENTION ? { deleteRunAfterMs: 30 * DAY_MS } : 'off',
      runsPerScenario: RUNS,
    };

    await runAll(server, SCENARIOS[0]!, 20, heard);
    await sleep(1000);
    const warm = await collected();
    report.processAfterWarmUp = {
      rssMiB: mib(warm.rss!),
      heapUsedAfterGcMiB: mib(warm.heapUsed!),
    };

    if (isRedis) {
      // One idle app process: what it asks of Redis and of its own CPU.
      const i0 = await redisCounters(redis);
      const p0 = await processStats();
      await sleep(10_000);
      const i1 = await redisCounters(redis);
      const p1 = await processStats();
      report.idle = {
        redisCommandsPerSec: Math.round((i1.commands - i0.commands) / 10),
        redisCpuPct: Math.round((i1.cpuMs - i0.cpuMs) / 100) / 100,
        appCpuPct: Math.round((p1.cpuMs! - p0.cpuMs!) / 100) / 100,
      };
      console.log(JSON.stringify(report.idle));
    }

    const scenarios: Record<string, unknown>[] = [];
    let lastRunIds: string[] = [];
    for (const scenario of SCENARIOS) {
      const before = isRedis ? await usageOf(redis, prefix) : {};
      const c0 = await redisCounters(redis);
      const p0 = await processStats();
      const startedAt = Date.now();
      lastRunIds = await runAll(server, scenario, RUNS, heard);
      const wallMs = Date.now() - startedAt;
      // Acks and receipts settle; expiring keys are still counted.
      await sleep(1500);
      const c1 = await redisCounters(redis);
      const p1 = await processStats();
      const after = isRedis ? await usageOf(redis, prefix) : {};
      const gc = await collected();
      const stored = perRun(before, after, RUNS);
      const row = {
        scenario: scenario.name,
        steps: scenario.steps,
        ...(isRedis && {
          ...stored,
          bytesPerStep: Math.round(stored.bytesPerRun / scenario.steps),
          usedMemoryPerRun: Math.round((c1.usedMemory - c0.usedMemory) / RUNS),
          redisCpuUsPerRun: Math.round(((c1.cpuMs - c0.cpuMs) * 1000) / RUNS),
          redisCommandsPerRun: Math.round((c1.commands - c0.commands) / RUNS),
          netInBytesPerRun: Math.round((c1.netIn - c0.netIn) / RUNS),
          netOutBytesPerRun: Math.round((c1.netOut - c0.netOut) / RUNS),
        }),
        appCpuMsPerRun:
          Math.round(((p1.cpuMs! - p0.cpuMs!) / RUNS) * 100) / 100,
        appPeakRssMiB: mib(p1.peakRss!),
        appPeakHeapUsedMiB: mib(p1.peakHeapUsed!),
        appRssAfterGcMiB: mib(gc.rss!),
        appHeapUsedAfterGcMiB: mib(gc.heapUsed!),
        runsPerSec: Math.round((RUNS / wallMs) * 1000),
      };
      scenarios.push(row);
      console.log(JSON.stringify(row));
    }
    report.scenarios = scenarios;

    if (isRedis) {
      // One run of the last scenario, key by key: where its bytes are.
      const sample = lastRunIds[0]!;
      const sampleKeys = (await redis.keys(`${prefix}:{${sample}}:*`)).sort();
      const anatomy: Record<string, unknown>[] = [];
      for (const key of sampleKeys) {
        const type = await redis.type(key);
        const row: Record<string, unknown> = {
          key: key.slice(prefix.length + 1).replace(sample, 'RUN'),
          type,
          encoding: await redis.object('ENCODING', key),
          bytes: await redis.call('MEMORY', 'USAGE', key, 'SAMPLES', 0),
        };
        if (type === 'hash') {
          const fields = await redis.hgetallBuffer(key);
          row.fields = Object.fromEntries(
            Object.entries(fields).map(([name, value]) => [
              name,
              value.byteLength,
            ])
          );
        }
        anatomy.push(row);
      }
      report.sampleRun = { scenario: SCENARIOS.at(-1)!.name, keys: anatomy };
      report.sampleEventMeta = await redis.hget(
        `${prefix}:{${sample}}:ev`,
        '3'
      );

      // What stays once the last scenario's data is deleted on request.
      const world = createWorld({ url, keyPrefix: prefix });
      const beforeDelete = await usageOf(redis, prefix);
      for (let i = 0; i < lastRunIds.length; i += 100) {
        const runIds = lastRunIds.slice(i, i + 100);
        for (let attempt = 0; attempt < 50; attempt++) {
          const deleteDataMany = world.runs.deleteDataMany;
          if (!deleteDataMany) throw new Error('no runs.deleteDataMany');
          const { results } = await deleteDataMany({ runIds });
          const more = results.filter(
            (r) => r.outcome === 'failed' && r.code === 'deletion_in_progress'
          );
          if (more.length === 0) break;
          await world.runMaintenance();
        }
      }
      for (let i = 0; i < 20; i++) await world.runMaintenance();
      const afterDelete = await usageOf(redis, prefix);
      const freed = perRun(beforeDelete, afterDelete, RUNS);
      const lastStored = (scenarios.at(-1) as { bytesPerRun: number })
        .bytesPerRun;
      report.afterDeleteData = {
        scenario: SCENARIOS.at(-1)!.name,
        freedBytesPerRun: -freed.bytesPerRun,
        keptBytesPerRun: lastStored + freed.bytesPerRun,
        byKind: freed.byKind,
      };
      console.log(JSON.stringify(report.afterDeleteData));
      await world.close();

      // Payload bytes stored per payload byte written: a run's input, one
      // step's input and output, and the run's output.
      const size = 256 * 1024;
      const payload = (seed: number) => new Uint8Array(size).fill(seed);
      const payloadPrefix = uniquePrefix('footprint-payload');
      const amplified = createWorld({ url, keyPrefix: payloadPrefix });
      const create = createOf(amplified);
      const runId = newRunId();
      const specVersion = 10;
      const inBand = async () => ({
        inBand: true,
        expectedSeqInBand: (await amplified.events.list({ runId })).snapshot!
          .seqInBand,
      });
      await create(
        runId,
        event('run_created', {
          specVersion,
          eventData: {
            deploymentId: 'dpl_bench',
            workflowName: 'wf',
            input: payload(1),
          },
        })
      );
      await create(
        runId,
        event('run_started', { specVersion }),
        await inBand()
      );
      await create(
        runId,
        event('step_started', {
          correlationId: 'step_1',
          specVersion,
          eventData: { stepName: 'add', input: payload(2), inline: true },
        }),
        await inBand()
      );
      await create(
        runId,
        event('step_completed', {
          correlationId: 'step_1',
          specVersion,
          eventData: { result: payload(3) },
        }),
        await inBand()
      );
      await create(
        runId,
        event('run_completed', {
          specVersion,
          eventData: { output: payload(4) },
        }),
        await inBand()
      );
      const payloadUsage = await usageOf(redis, payloadPrefix);
      const storedBytes = Object.values(payloadUsage).reduce(
        (sum, row) => sum + row.bytes,
        0
      );
      report.payloadAmplification = {
        payloadBytesWritten: 4 * size,
        bytesStored: storedBytes,
        ratio: Math.round((storedBytes / (4 * size)) * 100) / 100,
        byKind: Object.fromEntries(
          Object.entries(payloadUsage)
            .sort((x, y) => y[1].bytes - x[1].bytes)
            .slice(0, 4)
        ),
      };
      console.log(JSON.stringify(report.payloadAmplification));
      await amplified.close();

      report.afterDeleteRun = await deleteWhole(redis, url, prefix);
      console.log(JSON.stringify(report.afterDeleteRun));
      report.finishCost = await finishCost(redis, url);
      console.log(JSON.stringify(report.finishCost));
    }

    if (HEAP_PROFILE) {
      await writeFile(`${statsFile}.profile`, '1');
      let bytes: Record<string, number> | undefined;
      for (let i = 0; i < 100 && !bytes; i++) {
        await sleep(200);
        bytes = await readFile(`${statsFile}.profile.json`, 'utf8').then(
          (text) => JSON.parse(text) as Record<string, number>,
          () => undefined
        );
      }
      const total = Object.values(bytes ?? {}).reduce((a, b) => a + b, 0);
      report.allocatedByPackage = Object.fromEntries(
        Object.entries(bytes ?? {})
          .sort((a, b) => b[1] - a[1])
          .slice(0, 12)
          .map(([name, size]) => [
            name,
            `${mib(size)} MiB (${Math.round((size / total) * 100)}%)`,
          ])
      );
      console.log(JSON.stringify(report.allocatedByPackage));
    }

    // The app process once the load is over.
    await sleep(3000);
    const end = await collected();
    report.processAtEnd = {
      rssMiB: mib(end.rss!),
      peakRssMiB: mib(end.peakRss!),
      heapUsedAfterGcMiB: mib(end.heapUsed!),
      peakHeapUsedMiB: mib(end.peakHeapUsed!),
    };

    subscriber?.disconnect();
    redis.disconnect();
    await mkdir('.bench', { recursive: true });
    await writeFile(OUT, `${JSON.stringify(report, null, 2)}\n`);
    expect(scenarios).toHaveLength(SCENARIOS.length);
  }
);
