#!/usr/bin/env node
/**
 * Accountable soak for this World (see docs/redis-recovery.md, "Soak").
 *
 *   pnpm build
 *   node scripts/redis-soak.mjs --profile smoke        # about 1.5 minutes
 *   node scripts/redis-soak.mjs --profile long         # about 13 minutes
 *   node scripts/redis-soak.mjs --profile long --seed 7 --duration 300
 *
 * One owned `redis-server` (and, in `long`, an owned replica) on loopback,
 * behind an owned TCP proxy that the soak uses to drop every connection.
 * The built package in `dist/` runs in the parent (a producer) and in
 * forked worker processes (consumers). For `--duration` the producer
 * starts runs (plain, step, sleep, hook, slow), sends tasks, duplicate
 * sends under one idempotency key, extra wakes and hook resumes, and
 * writes a long-lived binary stream. Meanwhile the soak:
 *
 * - drops every connection through the proxy (reconnects, lost replies);
 * - kills a worker with SIGKILL while it runs a slow task (worker churn);
 * - replaces build A's workers with build B's halfway, so sleeping and
 *   hook-waiting runs span two builds;
 * - lowers `maxmemory` under `noeviction` until Redis refuses writes,
 *   holds it, restores it and requires a probe task to complete.
 *
 * Then it stops producing and drains for a bounded window. An external
 * ledger (in this process and in `ledger.jsonl`) records every logical
 * operation with its receipt (outcome and message id), every delivery the
 * handlers report, and every fault. Reconciliation compares the ledger
 * with what Redis independently holds afterwards. Every accepted
 * operation must end complete, covered (a coalesced wake, a deduplicated
 * send), outstanding for a valid reason (a deliberately future timer, a
 * hook nobody resumed) or parked as expected. An unknown outcome must be
 * resolved by the handler ledger or by Redis. Anything else fails the run,
 * as do evictions, leaked messages or gates, a stalled recovery and a fault
 * that never happened (a vacuous run).
 *
 * Safety: the same rules as scripts/redis-recovery.mjs. Only processes
 * this script starts, on 127.0.0.1 and fresh ports, in a temporary
 * directory; the server's identity is checked before every fault; every
 * inherited WORKFLOW_*, REDIS_* and PORT variable is removed; no URL can
 * be passed in. The report holds ids, counts, timings, digests and error
 * categories, never payloads, error text or credentials.
 *
 * Needs `dist/` and `redis-server` (7.0 or later) on PATH. Exit code 0
 * only when every check passed and every owned process is gone.
 */
import { execFileSync, fork, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const SCRIPT = fileURLToPath(import.meta.url);
const ROOT = path.resolve(path.dirname(SCRIPT), '..');
const DIST = path.join(ROOT, 'dist');
const QUEUE_PREFIX = '__wkf_workflow_';
/** Tasks and steps: a queue of its own, which covers no run's work. */
const QUEUE = `${QUEUE_PREFIX}soak`;
/** A run's wakes go to its workflow's queue, as the runtime sends them. */
const wakeQueue = (workflowName) => `${QUEUE_PREFIX}${workflowName}`;
/** A loopback port nothing listens on: any ambient use fails loudly. */
const REFUSED_URL = 'redis://127.0.0.1:1';
const LEASE_MS = 2000;

/**
 * Workload and fault schedule. Seeds are fixed per profile so a run can be
 * repeated; `--seed` and `--duration` override them.
 */
export const PROFILES = {
  smoke: {
    seed: 15001,
    workers: 2,
    durationMs: 25_000,
    drainMs: 45_000,
    tickMs: 60,
    dropEveryMs: 6_000,
    churnEveryMs: 8_000,
    switchAt: 0.45,
    pressureAt: 0.7,
    pressureHoldMs: 3_000,
    pressureHeadroomBytes: 2 * 1024 * 1024,
    recoveryMs: 20_000,
    streamEveryMs: 200,
    longSleeps: 2,
    idleHooks: 2,
    replica: false,
  },
  long: {
    seed: 15002,
    workers: 3,
    durationMs: 600_000,
    drainMs: 90_000,
    tickMs: 40,
    dropEveryMs: 20_000,
    churnEveryMs: 15_000,
    switchAt: 0.5,
    pressureAt: 0.65,
    pressureHoldMs: 15_000,
    pressureHeadroomBytes: 4 * 1024 * 1024,
    recoveryMs: 30_000,
    streamEveryMs: 150,
    longSleeps: 5,
    idleHooks: 5,
    replica: true,
  },
};

/** A completion this close to a fault may have lost its acknowledgement. */
export const SETTLE_WINDOW_MS = 2 * LEASE_MS + 1000;
/** A coalesced re-run follows its own completion on the same worker. */
export const RERUN_GAP_MS = LEASE_MS / 2;

// ---------------------------------------------------------------------------
// Reconciliation (pure; tested in test/release-gates.test.ts)

const FINAL_OK = new Set(['complete', 'outstanding']);

/**
 * Classifies every ledger operation against the handler ledger and the
 * state observed in Redis after the drain.
 *
 * - `ops`: `{ id, kind, outcome, at, ... }`; `outcome` is `accepted`,
 *   `refused` (a definite refusal) or `unknown`. Kinds: `task`, `dedupe`
 *   (`sends`), `run` (`runId`, `program`), `wake`/`timer`/`step`
 *   (`runId`, `mid`), `resume` (`runId`), `chunk` (`stream`, `index`,
 *   `digest`).
 * - `deliveries`: `{ worker, mid, key, dc, enteredAt, doneAt?, result? }`,
 *   `key` being the task id or the run id.
 * - `observed`: `{ now, settled, messages: { [mid]: { state, score } },
 *   runs: { [runId]: { status, waiting, timerDue, hookPresent,
 *   hookReceived } | null }, streams: { [name]: { chunks, done } } }`.
 * - `faults`: `{ kind, at, until?, worker?, workers?, lossFrom?, lossTo? }`.
 *   Only a `promotion` or `restore` fault with a loss window explains
 *   missing history; drops, kills, switches and pressure explain retries.
 *
 * Returns `{ classes, totals, failures, retries }`. `failures` empty means
 * every operation is accounted for.
 */
export function reconcile({ ops, deliveries, observed, faults }) {
  const classes = {};
  const failures = [];
  const retries = { legit: 0, reruns: 0, settleAtRisk: 0 };
  const fail = (op, reason, detail) => {
    classes[op.id] = 'failed';
    failures.push({
      id: op.id,
      kind: op.kind,
      reason,
      ...(detail && { detail }),
    });
  };
  const byMid = groupBy(deliveries, (d) => d.mid);
  const byKey = groupBy(deliveries, (d) => d.key);
  const lossExplained = (at) =>
    faults.some(
      (f) =>
        (f.kind === 'promotion' || f.kind === 'restore') &&
        at >= f.lossFrom &&
        at <= f.lossTo
    );
  const settleAtRisk = (doneAt, worker) =>
    faults.some((f) => {
      if (f.kind === 'drop' || f.kind === 'pressure') {
        // An acknowledgement still in flight when the fault began.
        return (
          doneAt >= f.at - 1000 &&
          doneAt <= (f.until ?? f.at) + SETTLE_WINDOW_MS
        );
      }
      if (f.kind === 'kill' || f.kind === 'switch') {
        const hit = f.worker === worker || f.workers?.includes(worker);
        return hit && f.at >= doneAt - 50 && f.at <= doneAt + SETTLE_WINDOW_MS;
      }
      return false;
    });
  const ended = (d) =>
    faults.some(
      (f) =>
        (f.kind === 'kill' || f.kind === 'switch') &&
        (f.worker === d.worker || f.workers?.includes(d.worker)) &&
        (f.until ?? f.at) >= d.enteredAt
    );

  /** One message's deliveries: completions, and whether each repeat is explained. */
  const account = (op, mid) => {
    const list = [...(byMid.get(mid) ?? [])].sort(
      (a, b) => a.enteredAt - b.enteredAt
    );
    let completed = 0;
    for (let i = 0; i < list.length; i++) {
      const d = list[i];
      // `rescheduled` and `error` answers ask for another delivery.
      if (d.result === 'ok') completed += 1;
      else if (d.result === undefined && !ended(d)) {
        fail(op, 'unfinished-delivery', { mid, worker: d.worker });
        return -1;
      }
      if (i === 0) continue;
      const prev = list[i - 1];
      if (prev.result !== 'ok') {
        retries.legit += 1;
      } else if (
        d.worker === prev.worker &&
        d.dc > prev.dc &&
        d.enteredAt - prev.doneAt <= RERUN_GAP_MS
      ) {
        retries.reruns += 1;
      } else if (settleAtRisk(prev.doneAt, prev.worker)) {
        retries.settleAtRisk += 1;
      } else {
        fail(op, 'multiply-accounted', { mid, deliveries: list.length });
        return -1;
      }
    }
    return completed;
  };

  /** A queued message's end: delivered, still held, or gone undelivered. */
  const classifyMessage = (op, mid, { coveredBy, futureOk }) => {
    const completed = account(op, mid);
    if (completed < 0) return;
    if (completed > 0) {
      classes[op.id] = 'complete';
      return;
    }
    const held = observed.messages[mid];
    if (held?.state === 'parked') {
      if (op.expectPark) classes[op.id] = 'parked-expected';
      else fail(op, 'silent-parking', { mid });
    } else if (held) {
      if (futureOk && held.score > observed.now) {
        classes[op.id] = 'outstanding';
      } else {
        fail(op, 'stalled', { mid, state: held.state });
      }
    } else if (coveredBy?.()) {
      classes[op.id] = 'covered';
    } else if (lossExplained(op.at)) {
      classes[op.id] = 'explained-loss';
    } else {
      fail(op, 'lost', { mid });
    }
  };

  const refusedCheck = (op, present) => {
    if (present) fail(op, 'refused-but-accepted');
    else classes[op.id] = 'refused';
  };

  // Runs first: wakes, timers, steps and resumes are judged by their run.
  for (const op of ops.filter((o) => o.kind === 'run')) {
    const run = observed.runs[op.runId];
    if (op.outcome === undefined) fail(op, 'outcome-missing');
    else if (op.outcome === 'refused') refusedCheck(op, run);
    else if (op.outcome === 'unknown' && !run) classes[op.id] = 'not-accepted';
    else if (!run) {
      if (lossExplained(op.at)) classes[op.id] = 'explained-loss';
      else fail(op, 'lost');
    } else if (run.status === 'completed') classes[op.id] = 'complete';
    else if (
      op.program === 'sleeplong' &&
      run.waiting === 'timer' &&
      run.timerDue > observed.now
    ) {
      classes[op.id] = 'outstanding';
    } else if (
      op.program === 'hookidle' &&
      run.waiting === 'hook' &&
      run.hookPresent &&
      !run.hookReceived
    ) {
      classes[op.id] = 'outstanding';
    } else {
      fail(op, 'stalled-run', { status: run.status, waiting: run.waiting });
    }
  }
  const runOk = (runId) =>
    ops.some(
      (o) =>
        o.kind === 'run' && o.runId === runId && FINAL_OK.has(classes[o.id])
    ) || runId === undefined;

  for (const op of ops) {
    if (op.kind === 'run' || op.kind === 'chunk') continue;
    if (op.kind === 'dedupe') {
      const sends = op.sends ?? [];
      if (sends.some((s) => s.outcome === undefined)) {
        fail(op, 'outcome-missing');
        continue;
      }
      const mids = new Set(
        sends.filter((s) => s.outcome === 'accepted').map((s) => s.mid)
      );
      const delivered = new Set((byKey.get(op.id) ?? []).map((d) => d.mid));
      if (mids.size > 1 || delivered.size > 1) {
        fail(op, 'dedupe-broken', {
          mids: mids.size,
          delivered: delivered.size,
        });
        continue;
      }
      const mid = [...mids][0] ?? [...delivered][0];
      if (!mid) {
        if (sends.every((s) => s.outcome === 'refused')) {
          classes[op.id] = 'refused';
        } else if (observed.settled) classes[op.id] = 'not-accepted';
        else fail(op, 'unresolved');
        continue;
      }
      classifyMessage(op, mid, {});
      continue;
    }
    if (op.outcome === undefined) {
      fail(op, 'outcome-missing');
      continue;
    }
    if (op.kind === 'task') {
      const seen = byKey.get(op.id) ?? [];
      const mids = new Set(seen.map((d) => d.mid));
      if (op.outcome === 'refused') {
        refusedCheck(op, seen.length > 0 || observed.messages[op.mid]);
        continue;
      }
      if (mids.size > 1 || (op.mid && mids.size === 1 && !mids.has(op.mid))) {
        fail(op, 'multiply-accounted', { messages: mids.size });
        continue;
      }
      const mid = op.mid ?? [...mids][0];
      if (!mid) {
        // Unknown and never delivered: nothing in Redis can deliver it
        // once the queue settled.
        if (observed.settled) classes[op.id] = 'not-accepted';
        else fail(op, 'unresolved');
        continue;
      }
      classifyMessage(op, mid, {});
      continue;
    }
    if (op.kind === 'resume') {
      const run = observed.runs[op.runId];
      if (op.outcome === 'refused') refusedCheck(op, run?.hookReceived);
      else if (run?.hookReceived || op.outcome === 'accepted') {
        if (runOk(op.runId) && run?.status === 'completed') {
          classes[op.id] = 'complete';
        } else fail(op, 'resume-not-consumed');
      } else classes[op.id] = 'not-accepted';
      continue;
    }
    // wake, timer, step: a run's message.
    if (op.outcome === 'refused') {
      refusedCheck(
        op,
        op.mid && (byMid.has(op.mid) || observed.messages[op.mid])
      );
      continue;
    }
    if (!op.mid) {
      // An unknown send without a receipt: its run decides.
      if (runOk(op.runId)) classes[op.id] = 'covered';
      else fail(op, 'unresolved');
      continue;
    }
    classifyMessage(op, op.mid, {
      coveredBy: () => runOk(op.runId),
      futureOk: op.kind === 'timer',
    });
  }

  for (const [stream, chunkOps] of groupBy(
    ops.filter((o) => o.kind === 'chunk'),
    (o) => o.stream
  )) {
    const result = checkStream(chunkOps, observed.streams[stream]);
    Object.assign(classes, result.classes);
    failures.push(...result.failures);
  }

  const totals = {};
  for (const value of Object.values(classes)) {
    totals[value] = (totals[value] ?? 0) + 1;
  }
  return { classes, totals, failures, retries };
}

/**
 * A stream read back must be exactly its accepted chunks, in order, with
 * each unknown chunk present once in its place or absent, no refused
 * chunk, nothing extra, and the stream closed.
 */
export function checkStream(chunkOps, actual) {
  const classes = {};
  const failures = [];
  const fail = (op, reason) => {
    classes[op.id] = 'failed';
    failures.push({ id: op.id, kind: 'chunk', stream: op.stream, reason });
  };
  const chunks = actual?.chunks ?? [];
  const sorted = [...chunkOps].sort((a, b) => a.index - b.index);
  let at = 0;
  for (const [i, op] of sorted.entries()) {
    if (op.outcome === undefined) {
      fail(op, 'outcome-missing');
      continue;
    }
    if (at < chunks.length && chunks[at] === op.digest) {
      at += 1;
      if (op.outcome === 'refused') fail(op, 'refused-but-accepted');
      else classes[op.id] = 'complete';
    } else if (op.outcome === 'accepted') {
      // A later chunk in this place: this one is missing. Anything else:
      // different bytes in its place, so move past them.
      const later = sorted.slice(i + 1).some((o) => o.digest === chunks[at]);
      fail(op, later ? 'lost-or-reordered' : 'corrupted');
      if (!later && at < chunks.length) at += 1;
    } else {
      classes[op.id] = op.outcome === 'refused' ? 'refused' : 'not-accepted';
    }
  }
  const name = chunkOps[0]?.stream;
  if (at < chunks.length) {
    failures.push({
      id: `${name}:extra`,
      kind: 'chunk',
      stream: name,
      reason: 'unexpected-chunks',
      detail: { extra: chunks.length - at },
    });
  }
  if (actual?.done !== true) {
    failures.push({
      id: `${name}:done`,
      kind: 'chunk',
      stream: name,
      reason: 'stream-not-closed',
    });
  }
  return { classes, failures };
}

function groupBy(items, key) {
  const map = new Map();
  for (const item of items) {
    const k = key(item);
    if (!map.has(k)) map.set(k, []);
    map.get(k).push(item);
  }
  return map;
}

// ---------------------------------------------------------------------------
// Shared runtime helpers

const digest = (bytes) =>
  createHash('sha256').update(bytes).digest('hex').slice(0, 16);

/** Deterministic PRNG (mulberry32). */
function prng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
/** A `wrun_` ULID with the current time and seeded randomness. */
function runIdFrom(random) {
  let time = Date.now();
  let head = '';
  for (let i = 0; i < 10; i++) {
    head = CROCKFORD[time % 32] + head;
    time = Math.floor(time / 32);
  }
  let tail = '';
  for (let i = 0; i < 16; i++) tail += CROCKFORD[Math.floor(random() * 32)];
  return `wrun_${head}${tail}`;
}

/** An error's category only: its message can carry command arguments. */
function outcomeOf(error) {
  if (error?.code === 'REDIS_WRITE_OUTCOME_UNKNOWN') return 'unknown';
  if (/^OOM /.test(String(error?.message ?? ''))) return 'refused';
  return 'unknown';
}

function categoryOf(error) {
  if (/^OOM /.test(String(error?.message ?? ''))) return 'oom';
  return error?.code ?? error?.name ?? 'error';
}

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

function accepts(port) {
  return new Promise((resolve) => {
    const socket = net.connect({ host: '127.0.0.1', port });
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('error', () => resolve(false));
  });
}

function isAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code !== 'ESRCH';
  }
}

function exited(child, timeoutMs) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve(true);
  }
  return Promise.race([
    new Promise((resolve) => child.once('exit', () => resolve(true))),
    sleep(timeoutMs).then(() => false),
  ]);
}

function onPath(binary) {
  for (const dir of (process.env.PATH ?? '').split(path.delimiter)) {
    const candidate = path.join(dir, binary);
    try {
      fs.accessSync(candidate, fs.constants.X_OK);
      return fs.realpathSync(candidate);
    } catch {}
  }
  return undefined;
}

function infoOf(text) {
  const fields = {};
  for (const line of text.split('\r\n')) {
    const at = line.indexOf(':');
    if (at > 0 && !line.startsWith('#')) {
      fields[line.slice(0, at)] = line.slice(at + 1);
    }
  }
  return fields;
}

let Redis;
let sdk;
let World;

function rawClient(port) {
  const client = new Redis({
    host: '127.0.0.1',
    port,
    lazyConnect: true,
    maxRetriesPerRequest: 1,
    enableOfflineQueue: false,
    retryStrategy: () => null,
  });
  client.on('error', () => {});
  return client;
}

/** The server on `port` is the owned child `pid`, in `dir`, on loopback. */
async function verifyIdentity(client, { port, pid, dir }) {
  const details = infoOf(await client.info('server'));
  const [, gotDir] = await client.config('GET', 'dir');
  const [, bind] = await client.config('GET', 'bind');
  if (
    Number(details.process_id) !== pid ||
    Number(details.tcp_port) !== port ||
    fs.realpathSync(gotDir) !== dir ||
    bind !== '127.0.0.1'
  ) {
    const error = new Error('the server is not the owned child; refusing');
    error.category = 'ownership';
    throw error;
  }
  return details;
}

// ---------------------------------------------------------------------------
// Worker process (`--internal-worker`): a consumer on the built package

async function runWorker() {
  if (!process.connected) {
    console.error('A soak worker requires the soak parent');
    process.exit(2);
  }
  process.once('disconnect', () => process.exit(1));
  const config = await new Promise((resolve) =>
    process.once('message', resolve)
  );
  const { id, build, proxyPort, redisPort, redisPid, redisDir, prefix } =
    config;
  if (!prefix?.startsWith('soak:') || !Number.isInteger(proxyPort)) {
    process.exit(2);
  }
  ({ Redis } = await import('ioredis'));
  const check = rawClient(proxyPort);
  try {
    await check.connect();
    await verifyIdentity(check, {
      port: redisPort,
      pid: redisPid,
      dir: redisDir,
    });
  } finally {
    check.disconnect();
  }
  sdk = await import('@workflow/world');
  World = await import(pathToFileURL(path.join(DIST, 'index.js')).href);
  const SPEC = sdk.SPEC_VERSION_RATE_LIMITS;
  const send = (message) => process.send?.({ worker: id, ...message });
  // Lease and parking warnings are signals; keep only their first argument.
  console.warn = (first) => send({ t: 'warn', text: String(first) });
  console.error = (first) => send({ t: 'log', text: String(first) });

  const world = World.createWorld({
    url: `redis://127.0.0.1:${proxyPort}`,
    keyPrefix: prefix,
    deploymentId: build,
    workerConcurrency: 16,
    pollIntervalMs: 100,
    visibilityTimeoutMs: LEASE_MS,
    recoveryIntervalMs: 2000,
    recoveryGraceMs: 2000,
    drainTimeoutMs: 3000,
    diagnostics: {
      sink: (batch) => send({ t: 'diag', batch }),
      flushIntervalMs: 1000,
      sampleIntervalMs: 0,
    },
  });

  const reportSend = async (kind, runId, body, options, queue = QUEUE) => {
    try {
      const { messageId } = await world.queue(queue, body, options);
      send({ t: 'sent', kind, runId, mid: messageId, outcome: 'accepted' });
    } catch (error) {
      send({ t: 'sent', kind, runId, outcome: outcomeOf(error) });
      throw error;
    }
  };
  const wakeBody = (runId) => ({ runId, runSpecVersion: SPEC });

  async function runStep({ runId, stepId }) {
    const run = await world.runs.get(runId);
    if (run.status !== 'pending' && run.status !== 'running') return;
    const log = await world.events.list({ runId, pagination: { limit: 1000 } });
    const has = (type) =>
      log.data.some((e) => e.eventType === type && e.correlationId === stepId);
    if (!has('step_completed')) {
      if (!has('step_started')) {
        await world.events.create(runId, {
          eventType: 'step_started',
          specVersion: SPEC,
          correlationId: stepId,
        });
      }
      await world.events.create(runId, {
        eventType: 'step_completed',
        specVersion: SPEC,
        correlationId: stepId,
        eventData: { result: new Uint8Array([7]) },
      });
    }
    await reportSend(
      'wake',
      runId,
      wakeBody(runId),
      {},
      wakeQueue(run.workflowName)
    );
  }

  async function orchestrate({ runId }, meta) {
    let run;
    try {
      run = await world.runs.get(runId);
    } catch (error) {
      // A start whose run_created never committed: nothing to drive.
      if (error?.name === 'WorkflowRunNotFoundError') return;
      throw error;
    }
    if (run.status !== 'pending' && run.status !== 'running') return;
    const [, program, arg] = run.workflowName.split('_');
    const log = await world.events.list({ runId, pagination: { limit: 1000 } });
    let seq = log.snapshot.seqInBand;
    const events = log.data;
    const of = (type, cid) =>
      events.find((e) => e.eventType === type && e.correlationId === cid);
    const write = async (event) => {
      await world.events.create(
        runId,
        { specVersion: SPEC, ...event },
        { inBand: true, expectedSeqInBand: seq }
      );
      seq += 1;
    };
    if (!events.some((e) => e.eventType === 'run_started')) {
      await write({ eventType: 'run_started' });
    }
    const complete = async () => {
      await write({
        eventType: 'run_completed',
        eventData: { output: new Uint8Array([1]) },
      });
      send({ t: 'completed', runId, build, at: Date.now() });
    };
    switch (program) {
      case 'plain':
        return complete();
      case 'slow':
        if (meta.deliveryCount === 1) {
          send({ t: 'slow', runId });
          await sleep(Number(arg));
        }
        return complete();
      case 'step': {
        const stepId = 'step_1';
        const stepBody = { runId, stepId, runSpecVersion: SPEC };
        const stepKey = { idempotencyKey: `step:${runId}:${stepId}` };
        if (!of('step_created', stepId)) {
          await write({
            eventType: 'step_created',
            correlationId: stepId,
            eventData: { stepName: 'soak', input: new Uint8Array([1]) },
          });
          return reportSend('step', runId, stepBody, stepKey);
        }
        if (of('step_completed', stepId)) return complete();
        // As the runtime does: only a redelivery re-sends the step.
        if (meta.deliveryCount > 1) {
          await reportSend('step', runId, stepBody, stepKey);
        }
        return;
      }
      case 'sleep':
      case 'sleeplong': {
        const waitId = 'wait_1';
        // Fixed by the run, so a retried creation arms the same timer.
        const resumeAt = +new Date(run.createdAt) + Number(arg);
        const arm = () =>
          reportSend(
            'timer',
            runId,
            wakeBody(runId),
            {
              delaySeconds: Math.max(0, (resumeAt - Date.now()) / 1000),
              idempotencyKey: `wait:${runId}:${waitId}`,
            },
            wakeQueue(run.workflowName)
          );
        const wait = of('wait_created', waitId);
        if (!wait) {
          // Timer first, as the runtime arms the earliest wait.
          await arm();
          await write({
            eventType: 'wait_created',
            correlationId: waitId,
            eventData: {
              resumeAt: new Date(resumeAt),
              creatorMessageId: meta.messageId,
            },
          });
          send({ t: 'armed', runId, build });
          return;
        }
        if (of('wait_completed', waitId)) return complete();
        if (resumeAt <= Date.now()) {
          await write({ eventType: 'wait_completed', correlationId: waitId });
          return complete();
        }
        if (wait.eventData.creatorMessageId === meta.messageId) await arm();
        const left = resumeAt - Date.now();
        // A wake slightly early comes back at the due time.
        if (left < 60_000) return { timeoutSeconds: Math.ceil(left / 1000) };
        return;
      }
      case 'hook':
      case 'hookidle': {
        // Hook ids are global, and `hook_<run>` is the run's start hook.
        const hookId = `hook_${runId.slice(5)}_w`;
        if (!of('hook_created', hookId)) {
          await write({
            eventType: 'hook_created',
            correlationId: hookId,
            eventData: { token: `soaktok-${runId}` },
          });
          return;
        }
        if (of('hook_received', hookId)) return complete();
        return;
      }
      default:
        // `holder`: the producer finishes it.
        return;
    }
  }

  let invocations = 0;
  world.registerHandler(
    QUEUE_PREFIX,
    world.createQueueHandler(QUEUE_PREFIX, async (body, meta) => {
      const inv = `${id}-${++invocations}`;
      const kind = body.task ? 'task' : body.stepId ? 'step' : 'wake';
      send({
        t: 'enter',
        inv,
        mid: meta.messageId,
        dc: meta.deliveryCount,
        kind,
        key: body.task ?? body.runId,
        at: Date.now(),
      });
      try {
        let result;
        if (kind === 'task') {
          if (body.slowMs) await sleep(body.slowMs);
        } else if (kind === 'step') await runStep(body);
        else result = await orchestrate(body, meta);
        send({
          t: 'done',
          inv,
          result: result?.timeoutSeconds === undefined ? 'ok' : 'rescheduled',
          at: Date.now(),
        });
        return result;
      } catch (error) {
        send({
          t: 'done',
          inv,
          result: 'error',
          error: categoryOf(error),
          at: Date.now(),
        });
        throw error;
      }
    })
  );

  process.on('message', (message) => {
    if (message !== 'close') return;
    world.close().then(
      () => process.exit(0),
      () => process.exit(1)
    );
  });
  const reportHealth = async () => {
    const h = await world.health();
    send({ t: 'health', live: h.live, ready: h.ready, at: Date.now() });
  };
  await world.start();
  send({ t: 'ready', build });
  setInterval(() => reportHealth().catch(() => {}), 1000).unref();
  await new Promise(() => {});
}

// ---------------------------------------------------------------------------
// Parent: owned processes

class Owned {
  constructor() {
    this.root = fs.mkdtempSync(path.join(os.tmpdir(), 'redis-soak-'));
    this.children = [];
    this.servers = [];
    this.listeners = [];
    this.clients = [];
    this.worlds = [];
  }

  dir(label) {
    const dir = path.join(this.root, label);
    fs.mkdirSync(dir, { recursive: true });
    return fs.realpathSync(dir);
  }

  track(child) {
    child.on('error', () => {
      this.processFailed = true;
    });
    if (!Number.isInteger(child.pid)) {
      throw Object.assign(new Error('a child did not start'), {
        category: 'process',
      });
    }
    this.children.push(child);
    return child;
  }

  async cleanup() {
    this.cleaning ??= (async () => {
      for (const world of this.worlds.splice(0)) {
        await Promise.race([world.close().catch(() => {}), sleep(5000)]);
      }
      for (const client of this.clients.splice(0)) client.disconnect();
      for (const listener of this.listeners.splice(0)) listener.close();
      for (const child of this.children) {
        if (child.exitCode === null && child.signalCode === null) {
          child.kill('SIGKILL');
        }
      }
      await Promise.all(this.children.map((child) => exited(child, 5000)));
      const survivors = this.children
        .filter((child) => isAlive(child.pid))
        .map((child) => child.pid);
      const portsStillOpen = [];
      for (const server of this.servers) {
        if (await accepts(server.port)) portsStillOpen.push(server.port);
      }
      fs.rmSync(this.root, { recursive: true, force: true });
      return {
        processes: this.children.length,
        survivors,
        portsStillOpen,
        directoryRemoved: !fs.existsSync(this.root),
      };
    })();
    return this.cleaning;
  }
}

async function startRedis(owned, { name, extra = [] }) {
  const binary = onPath('redis-server');
  if (!binary) {
    throw Object.assign(new Error('redis-server is not on PATH'), {
      category: 'environment',
    });
  }
  const dir = owned.dir(name);
  const port = await freePort();
  const child = owned.track(
    spawn(
      binary,
      [
        '--port',
        String(port),
        '--bind',
        '127.0.0.1',
        '--protected-mode',
        'yes',
        '--dir',
        dir,
        '--daemonize',
        'no',
        '--logfile',
        path.join(dir, 'redis.log'),
        '--save',
        '',
        '--appendonly',
        'yes',
        '--appendfsync',
        'everysec',
        '--maxmemory-policy',
        'noeviction',
        ...extra,
      ],
      { cwd: dir, stdio: 'ignore', env: { PATH: '' } }
    )
  );
  const server = { name, dir, port, child, binary };
  owned.servers.push(server);
  const deadline = Date.now() + 20_000;
  for (;;) {
    const client = rawClient(port);
    try {
      await client.connect();
      if (infoOf(await client.info('persistence')).loading === '0') {
        server.client = client;
        owned.clients.push(client);
        break;
      }
    } catch {}
    client.disconnect();
    if (child.exitCode !== null || Date.now() > deadline) {
      throw Object.assign(new Error(`${name}: redis-server did not start`), {
        category: 'process',
      });
    }
    await sleep(50);
  }
  server.version = (await assertOwned(server)).redis_version;
  return server;
}

function assertOwned(server) {
  return verifyIdentity(server.client, {
    port: server.port,
    pid: server.child.pid,
    dir: server.dir,
  });
}

/** An owned TCP proxy in front of Redis whose connections can be dropped. */
async function startProxy(owned, targetPort) {
  const sockets = new Set();
  const server = net.createServer((client) => {
    const upstream = net.connect({ host: '127.0.0.1', port: targetPort });
    const close = () => {
      client.destroy();
      upstream.destroy();
      sockets.delete(client);
    };
    sockets.add(client);
    client.on('error', close);
    upstream.on('error', close);
    client.on('close', close);
    upstream.on('close', close);
    client.pipe(upstream);
    upstream.pipe(client);
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  owned.listeners.push(server);
  const { port } = server.address();
  owned.servers.push({ name: 'proxy', port });
  return {
    port,
    dropAll() {
      const n = sockets.size;
      for (const socket of [...sockets]) socket.destroy();
      return n;
    },
  };
}

// ---------------------------------------------------------------------------
// Parent: the soak

function percentile(values, p) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[
    Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))
  ];
}

/** The commit, whether the tree was clean, and a digest of `dist/`. */
export function packageEvidence() {
  const files = [];
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else files.push(full);
    }
  };
  walk(DIST);
  const hash = createHash('sha256');
  for (const file of files.sort()) {
    hash.update(path.relative(DIST, file));
    hash.update(fs.readFileSync(file));
  }
  const pkg = JSON.parse(
    fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8')
  );
  let commit = 'unknown';
  let dirty = null;
  try {
    const git = (args) =>
      execFileSync('git', args, { cwd: ROOT, encoding: 'utf8' }).trim();
    commit = git(['rev-parse', 'HEAD']);
    dirty = git(['status', '--porcelain']) !== '';
  } catch {}
  return {
    name: pkg.name,
    version: pkg.version,
    distSha256: hash.digest('hex'),
    distFiles: files.length,
    commit,
    dirty,
  };
}

async function soak(options, owned) {
  const profile = { ...PROFILES[options.profile] };
  if (options.duration) profile.durationMs = options.duration * 1000;
  const seed = options.seed ?? profile.seed;
  const random = prng(seed);
  const pick = (weights) => {
    const total = Object.values(weights).reduce((a, b) => a + b, 0);
    let r = random() * total;
    for (const [key, weight] of Object.entries(weights)) {
      r -= weight;
      if (r < 0) return key;
    }
    return Object.keys(weights)[0];
  };
  const randomBytes = (n) => {
    const bytes = new Uint8Array(n);
    for (let i = 0; i < n; i++) bytes[i] = Math.floor(random() * 256);
    return bytes;
  };

  const outDir = path.resolve(
    options.out ??
      path.join(
        os.tmpdir(),
        `redis-soak-report-${options.profile}-${Date.now().toString(36)}`
      )
  );
  fs.mkdirSync(outDir, { recursive: true });
  const ledgerFile = path.join(outDir, 'ledger.jsonl');
  const ledgerOut = fs.createWriteStream(ledgerFile, { flags: 'w' });
  const record = (entry) => ledgerOut.write(`${JSON.stringify(entry)}\n`);

  // -- Servers, proxy and Worlds -------------------------------------------
  const primary = await startRedis(owned, { name: 'primary' });
  let replica;
  if (profile.replica) {
    replica = await startRedis(owned, {
      name: 'replica',
      extra: ['--replicaof', '127.0.0.1', String(primary.port)],
    });
  }
  const proxy = await startProxy(owned, primary.port);
  const prefix = `soak:${options.profile}:${seed}:${Date.now().toString(36)}`;
  const observer = primary.client;
  const SPEC = sdk.SPEC_VERSION_RATE_LIMITS;

  const scriptTimes = new Map();
  const counters = new Map();
  const absorb = (batch) => {
    for (const s of batch) {
      if (s.kind === 'timing' && s.name === 'redis.script_time') {
        const key = s.labels?.script ?? 'other';
        const t = scriptTimes.get(key) ?? { sum: 0, count: 0, max: 0 };
        t.sum += s.value;
        t.count += s.count ?? 1;
        t.max = Math.max(t.max, s.max ?? s.value);
        scriptTimes.set(key, t);
      } else if (s.kind === 'counter') {
        const label = Object.values(s.labels ?? {}).join(',');
        const key = label ? `${s.name}{${label}}` : s.name;
        counters.set(key, (counters.get(key) ?? 0) + s.value);
      }
    }
  };
  const producer = World.createWorld({
    url: `redis://127.0.0.1:${proxy.port}`,
    keyPrefix: prefix,
    skipWorkers: true,
    diagnostics: { sink: absorb, flushIntervalMs: 1000, sampleIntervalMs: 0 },
  });
  owned.worlds.push(producer);
  // Direct, not through the proxy: observations stay independent of faults.
  const monitor = World.createWorld({
    url: `redis://127.0.0.1:${primary.port}`,
    keyPrefix: prefix,
    skipWorkers: true,
  });
  owned.worlds.push(monitor);

  // -- Ledger ---------------------------------------------------------------
  const ops = [];
  const deliveries = new Map();
  const faults = [];
  const completedBy = new Map();
  const armedBy = new Map();
  const workerHealth = new Map();
  const notes = { warnings: 0, logs: 0, refusals: 0 };
  let opSeq = 0;
  const newOp = (kind, fields) => {
    const op = { id: `${kind}_${++opSeq}`, kind, ...fields };
    ops.push(op);
    return op;
  };
  const settle = (op, outcome, extra = {}) => {
    Object.assign(op, { outcome, at: Date.now(), ...extra });
    if (outcome === 'refused') notes.refusals += 1;
    record({ t: 'op', ...op });
  };
  const fault = (entry) => {
    faults.push(entry);
    record({ t: 'fault', ...entry });
    return entry;
  };

  // -- Workers ----------------------------------------------------------------
  const workers = new Map();
  const alive = (w) => w.child.exitCode === null && w.child.signalCode === null;
  let workerSeq = 0;
  const slowEntered = new Map();
  const onWorkerMessage = (message) => {
    const { worker } = message;
    switch (message.t) {
      case 'enter': {
        const d = {
          inv: message.inv,
          worker,
          mid: message.mid,
          kind: message.kind,
          key: message.key,
          dc: message.dc,
          enteredAt: message.at,
        };
        deliveries.set(message.inv, d);
        workers.get(worker)?.active.add(message.inv);
        break;
      }
      case 'done': {
        const d = deliveries.get(message.inv);
        if (d) {
          d.doneAt = message.at;
          d.result = message.result;
          if (message.error) d.error = message.error;
          record({ t: 'delivery', ...d });
        }
        workers.get(worker)?.active.delete(message.inv);
        break;
      }
      case 'sent': {
        const op = newOp(message.kind, { runId: message.runId, by: worker });
        settle(op, message.outcome, message.mid ? { mid: message.mid } : {});
        break;
      }
      case 'completed':
        completedBy.set(message.runId, {
          build: message.build,
          at: message.at,
        });
        break;
      case 'armed':
        armedBy.set(message.runId, message.build);
        break;
      case 'slow':
        slowEntered.get(message.runId)?.();
        break;
      case 'health':
        workerHealth.set(worker, message);
        break;
      case 'diag':
        absorb(message.batch);
        break;
      case 'warn':
        notes.warnings += 1;
        break;
      case 'log':
        notes.logs += 1;
        break;
      case 'ready':
        workers.get(worker)?.ready.resolve();
        break;
    }
  };
  const spawnWorker = (build) => {
    const id = `${build.slice(-1)}${++workerSeq}`;
    const child = owned.track(
      fork(SCRIPT, ['--internal-worker'], {
        stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
        env: {
          PATH: process.env.PATH,
          WORKFLOW_REDIS_URL: REFUSED_URL,
          REDIS_URL: REFUSED_URL,
        },
      })
    );
    const entry = {
      id,
      build,
      child,
      active: new Set(),
      ready: Promise.withResolvers(),
    };
    workers.set(id, entry);
    child.on('message', onWorkerMessage);
    child.send({
      id,
      build,
      proxyPort: proxy.port,
      redisPort: primary.port,
      redisPid: primary.child.pid,
      redisDir: primary.dir,
      prefix,
    });
    return entry;
  };
  const waitReady = (entries) =>
    Promise.race([
      Promise.all(entries.map((w) => w.ready.promise)),
      sleep(20_000).then(() => {
        throw Object.assign(new Error('workers did not start'), {
          category: 'timeout',
        });
      }),
    ]);

  // -- Producer operations --------------------------------------------------
  const pending = new Set();
  const track = (promise) => {
    const p = promise.catch(() => {});
    pending.add(p);
    p.finally(() => pending.delete(p));
  };
  let build = 'soak-a';
  const runs = new Map();
  const sendWake = async (runId) => {
    const op = newOp('wake', { runId, by: 'producer' });
    try {
      const name = runs.get(runId).workflowName;
      const { messageId } = await producer.queue(wakeQueue(name), {
        runId,
        runSpecVersion: SPEC,
      });
      settle(op, 'accepted', { mid: messageId });
    } catch (error) {
      settle(op, outcomeOf(error));
    }
  };
  const callLatency = [];
  const startRun = async (program, arg = '') => {
    const runId = runIdFrom(random);
    const op = newOp('run', { runId, program, build });
    const workflowName = `soak_${program}${arg === '' ? '' : `_${arg}`}`;
    runs.set(runId, { program, workflowName, startedAt: Date.now(), build });
    const started = Date.now();
    try {
      await producer.events.create(runId, {
        eventType: 'run_created',
        specVersion: SPEC,
        eventData: {
          deploymentId: build,
          workflowName,
          input: new Uint8Array([1]),
        },
      });
      settle(op, 'accepted');
      callLatency.push(Date.now() - started);
    } catch (error) {
      settle(op, outcomeOf(error));
    }
    if (op.outcome !== 'refused' && program !== 'holder') {
      await sendWake(runId);
    }
    return { runId, op };
  };
  const resumeHook = async (runId) => {
    const token = `soaktok-${runId}`;
    let hook;
    for (let i = 0; i < 60 && !hook; i++) {
      hook = await producer.hooks.getByToken(token).catch(() => undefined);
      if (!hook) await sleep(500);
    }
    // A hook that never appeared leaves its run waiting: the run fails.
    if (!hook) return;
    const op = newOp('resume', { runId });
    const payload = randomBytes(16);
    // The same resumeId converges a retry on the committed event; a
    // refusal under memory pressure is retried once the pressure ends.
    for (let attempt = 0; attempt < 30; attempt++) {
      try {
        await producer.events.create(
          runId,
          {
            eventType: 'hook_received',
            specVersion: SPEC,
            correlationId: hook.hookId,
            eventData: { token, payload },
          },
          {
            resumeId: `res_${runId}`,
            resumePayloadDigest: createHash('sha256')
              .update(payload)
              .digest('hex'),
          }
        );
        settle(op, 'accepted');
        break;
      } catch (error) {
        settle(op, outcomeOf(error));
        await sleep(1000);
      }
    }
    if (op.outcome !== 'refused') await sendWake(runId);
  };
  const sendTask = async ({ slowMs = 0, probe = false } = {}) => {
    const op = newOp('task', { probe });
    const body = { task: op.id, ...(slowMs && { slowMs }) };
    const started = Date.now();
    try {
      const { messageId } = await producer.queue(QUEUE, body);
      settle(op, 'accepted', { mid: messageId });
      callLatency.push(Date.now() - started);
    } catch (error) {
      settle(op, outcomeOf(error));
    }
    return op;
  };
  const sendDedupe = async () => {
    const op = newOp('dedupe', { sends: [] });
    const key = `idem-${op.id}`;
    const one = async () => {
      const send = {};
      op.sends.push(send);
      try {
        const { messageId } = await producer.queue(
          QUEUE,
          { task: op.id },
          { idempotencyKey: key }
        );
        Object.assign(send, { outcome: 'accepted', mid: messageId });
      } catch (error) {
        send.outcome = outcomeOf(error);
      }
    };
    await Promise.all([one(), one()]);
    op.at = Date.now();
    record({ t: 'op', ...op });
  };

  // The long-lived binary streams belong to a holder run.
  const holder = await startRun('holder');
  const streams = new Map();
  const writeChunk = (name, bytes) => {
    const s = streams.get(name) ?? { index: 0, chain: Promise.resolve() };
    streams.set(name, s);
    const op = newOp('chunk', {
      stream: name,
      index: s.index++,
      digest: digest(bytes),
      bytes: bytes.length,
    });
    s.chain = s.chain.then(async () => {
      try {
        await producer.streams.write(holder.runId, name, bytes);
        settle(op, 'accepted');
      } catch (error) {
        settle(op, outcomeOf(error));
      }
    });
    return s.chain.then(() => op);
  };

  // -- Samples ----------------------------------------------------------------
  const samples = [];
  const sample = async () => {
    const h = await monitor.health();
    samples.push({
      at: Date.now(),
      eligible: h.queue?.eligible,
      oldestEligibleAgeMs: h.queue?.oldestEligibleAgeMs,
      inflight: h.queue?.inflight,
      expiredLeases: h.queue?.expiredLeases,
      parked: h.queue?.parked,
      usedMemoryBytes: h.redis.usedMemoryBytes,
      evictedKeys: h.redis.evictedKeys,
      evictionPolicy: h.redis.evictionPolicyStatus,
      replicaLagSeconds: h.redis.replicaLagSeconds,
    });
  };

  // -- Run --------------------------------------------------------------------
  const initial = Array.from({ length: profile.workers }, () =>
    spawnWorker('soak-a')
  );
  await waitReady(initial);
  const coverage = {
    drops: 0,
    kills: 0,
    killedWithDelivery: 0,
    switched: false,
    pressureReached: false,
    probe: null,
  };
  const started = Date.now();
  const timers = [];
  const every = (ms, fn) => {
    const timer = setInterval(() => track(fn()), ms);
    timers.push(timer);
  };
  const at = (fraction, fn) => {
    const timer = setTimeout(
      () => track(fn()),
      Math.round(profile.durationMs * fraction)
    );
    timers.push(timer);
  };
  every(1000, sample);
  every(profile.dropEveryMs, async () => {
    await assertOwned(primary);
    const n = proxy.dropAll();
    coverage.drops += 1;
    fault({ kind: 'drop', at: Date.now(), connections: n });
  });
  every(profile.churnEveryMs, async () => {
    const live = [...workers.values()].filter(
      (w) => alive(w) && w.build === build && !w.closing
    );
    if (live.length === 0) return;
    // A slow task that some worker is inside when it dies.
    const op = await sendTask({ slowMs: 4000 });
    let victim;
    for (let i = 0; i < 60 && !victim; i++) {
      victim = live.find((w) =>
        [...w.active].some((inv) => deliveries.get(inv)?.key === op.id)
      );
      if (!victim) await sleep(50);
    }
    victim ??= live[Math.floor(random() * live.length)];
    if (victim.active.size > 0) coverage.killedWithDelivery += 1;
    victim.child.kill('SIGKILL');
    await exited(victim.child, 5000);
    coverage.kills += 1;
    fault({ kind: 'kill', worker: victim.id, at: Date.now() });
    const next = spawnWorker(victim.build);
    await waitReady([next]);
  });
  at(profile.switchAt, async () => {
    const old = [...workers.values()].filter(
      (w) => w.build === 'soak-a' && alive(w)
    );
    build = 'soak-b';
    const fresh = Array.from({ length: profile.workers }, () =>
      spawnWorker('soak-b')
    );
    await waitReady(fresh);
    const entry = fault({
      kind: 'switch',
      workers: old.map((w) => w.id),
      at: Date.now(),
    });
    for (const w of old) {
      w.closing = true;
      w.child.send('close');
    }
    for (const w of old) {
      if (!(await exited(w.child, 15_000))) w.child.kill('SIGKILL');
    }
    entry.until = Date.now();
    coverage.switched = true;
  });
  at(profile.pressureAt, async () => {
    await assertOwned(primary);
    const [, before] = await observer.config('GET', 'maxmemory');
    const used = Number(infoOf(await observer.info('memory')).used_memory);
    const entry = fault({ kind: 'pressure', at: Date.now() });
    await observer.config(
      'SET',
      'maxmemory',
      String(used + profile.pressureHeadroomBytes)
    );
    for (let i = 0; i < 400; i++) {
      const op = await writeChunk('ballast', randomBytes(64 * 1024));
      if (op.outcome === 'refused') {
        coverage.pressureReached = true;
        break;
      }
    }
    // Hold the pressure: more ballast keeps Redis at its limit while the
    // workload goes on, so ordinary writes are refused too.
    const holdUntil = Date.now() + profile.pressureHoldMs;
    while (Date.now() < holdUntil) {
      await writeChunk('ballast', randomBytes(16 * 1024));
      await sleep(100);
    }
    await assertOwned(primary);
    await observer.config('SET', 'maxmemory', before);
    entry.until = Date.now();
    // Recovery: a fresh task must complete after the pressure ends.
    const probe = await sendTask({ probe: true });
    const deadline = Date.now() + profile.recoveryMs;
    let completedAt;
    while (!completedAt && Date.now() < deadline) {
      completedAt = [...deliveries.values()].find(
        (d) => d.key === probe.id && d.result === 'ok'
      )?.doneAt;
      if (!completedAt) await sleep(100);
    }
    coverage.probe = {
      accepted: probe.outcome === 'accepted',
      recoveredMs: completedAt ? completedAt - entry.until : null,
      workersReady: await (async () => {
        // Each worker reports its health every second.
        for (let i = 0; i < 50; i++) {
          const ready = [...workers.values()]
            .filter((w) => alive(w) && !w.closing)
            .every((w) => workerHealth.get(w.id)?.ready === true);
          if (ready) return true;
          await sleep(100);
        }
        return false;
      })(),
    };
  });

  // Deliberate long sleeps and idle hooks: allowed to stay outstanding.
  for (let i = 0; i < profile.longSleeps; i++) {
    track(startRun('sleeplong', String(3_600_000)));
  }
  for (let i = 0; i < profile.idleHooks; i++) track(startRun('hookidle'));

  let nextChunk = Date.now();
  while (Date.now() - started < profile.durationMs) {
    const action = pick({
      plain: 24,
      step: 16,
      sleep: 12,
      hook: 12,
      slow: 4,
      task: 16,
      slowtask: 3,
      dedupe: 5,
      wake: 6,
    });
    switch (action) {
      case 'plain':
      case 'step':
        track(startRun(action));
        break;
      case 'sleep':
        track(startRun('sleep', String(1000 + Math.floor(random() * 7000))));
        break;
      case 'hook':
        track(
          startRun('hook').then(async ({ runId, op }) => {
            if (op.outcome === 'refused') return;
            await sleep(300 + Math.floor(random() * 3000));
            await resumeHook(runId);
          })
        );
        break;
      case 'slow': {
        // Wakes sent while the run's first delivery is inside its handler
        // are coalesced by the run gate.
        const ready = Promise.withResolvers();
        track(
          startRun('slow', '800').then(async ({ runId, op }) => {
            if (op.outcome === 'refused') return;
            slowEntered.set(runId, ready.resolve);
            await Promise.race([ready.promise, sleep(5000)]);
            slowEntered.delete(runId);
            await Promise.all([
              sendWake(runId),
              sendWake(runId),
              sendWake(runId),
            ]);
          })
        );
        break;
      }
      case 'task':
        track(sendTask());
        break;
      case 'slowtask':
        track(sendTask({ slowMs: 300 + Math.floor(random() * 1200) }));
        break;
      case 'dedupe':
        track(sendDedupe());
        break;
      case 'wake': {
        const active = [...runs.keys()].filter(
          (id) => id !== holder.runId && !completedBy.has(id)
        );
        if (active.length > 0) {
          track(sendWake(active[Math.floor(random() * active.length)]));
        }
        break;
      }
    }
    if (Date.now() >= nextChunk) {
      track(writeChunk('long', randomBytes(1 + Math.floor(random() * 2048))));
      nextChunk = Date.now() + profile.streamEveryMs;
    }
    await sleep(profile.tickMs);
  }
  const workloadMs = Date.now() - started;
  for (const timer of timers) {
    clearInterval(timer);
    clearTimeout(timer);
  }

  // -- Drain ------------------------------------------------------------------
  const drainStarted = Date.now();
  await Promise.race([Promise.all([...pending]), sleep(60_000)]);
  const unfinishedProducer = pending.size;
  for (const name of streams.keys()) {
    const s = streams.get(name);
    await s.chain;
    try {
      await producer.streams.close(holder.runId, name);
    } catch {
      // Judged by the read-back: a stream that is not closed fails.
    }
  }
  try {
    await producer.events.create(holder.runId, {
      eventType: 'run_completed',
      specVersion: SPEC,
      eventData: { output: new Uint8Array([1]) },
    });
  } catch {}
  const timersExpected = new Set();
  const observedDone = new Set();
  const settledNow = async () => {
    const now = Date.now();
    const inflight = await observer.zcard(`${prefix}:q:inflight`);
    const overdue = await observer.zcount(`${prefix}:q:due`, '-inf', now);
    const future = await observer.zrangebyscore(
      `${prefix}:q:due`,
      `(${now}`,
      '+inf'
    );
    const expected = ops.filter(
      (o) =>
        o.kind === 'timer' &&
        o.mid &&
        runs.get(o.runId)?.program === 'sleeplong'
    );
    for (const o of expected) timersExpected.add(o.mid);
    const unexpectedFuture = future.filter((id) => !timersExpected.has(id));
    let openRuns = 0;
    for (const [id, r] of runs) {
      if (
        id === holder.runId ||
        r.program === 'sleeplong' ||
        r.program === 'hookidle' ||
        completedBy.has(id) ||
        observedDone.has(id)
      ) {
        continue;
      }
      // A worker can die after writing run_completed and before saying so.
      const run = await monitor.runs.get(id).catch(() => undefined);
      if (run?.status === 'completed') observedDone.add(id);
      else openRuns += 1;
    }
    const running = [...deliveries.values()].filter((d) => {
      const w = workers.get(d.worker);
      return d.result === undefined && w && alive(w);
    }).length;
    return {
      ok:
        inflight === 0 &&
        overdue === 0 &&
        unexpectedFuture.length === 0 &&
        openRuns === 0 &&
        running === 0,
      inflight,
      overdue,
      unexpectedFuture: unexpectedFuture.length,
      openRuns,
      running,
    };
  };
  let drain;
  // Started runs whose run_created was refused or never committed are not
  // open; drop them from the open count once their outcome is known.
  for (const op of ops) {
    if (op.kind === 'run' && op.outcome !== 'accepted') {
      const exists = await monitor.runs.get(op.runId).then(
        () => true,
        () => false
      );
      if (!exists) runs.delete(op.runId);
    }
  }
  do {
    drain = await settledNow();
    if (drain.ok) break;
    await sleep(500);
  } while (Date.now() - drainStarted < profile.drainMs);
  const drainMs = Date.now() - drainStarted;
  // One more look after a quiet second: nothing new may appear.
  await sleep(1000);
  const finalDrain = await settledNow();
  await sample();

  // -- Observe ----------------------------------------------------------------
  const now = Date.now();
  const messages = {};
  let cursor = '0';
  const leftover = [];
  do {
    const [next, keys] = await observer.scan(
      cursor,
      'MATCH',
      `${prefix}:q:msg:*`,
      'COUNT',
      1000
    );
    cursor = next;
    for (const key of keys) {
      const mid = key.slice(`${prefix}:q:msg:`.length);
      const state = await observer.hget(key, 'state');
      const score = await observer.zscore(`${prefix}:q:due`, mid);
      messages[mid] = { state, score: score === null ? null : Number(score) };
      leftover.push(mid);
    }
  } while (cursor !== '0');
  const gates = [];
  cursor = '0';
  do {
    const [next, keys] = await observer.scan(
      cursor,
      'MATCH',
      `${prefix}:q:gate:*`,
      'COUNT',
      1000
    );
    cursor = next;
    gates.push(...keys);
  } while (cursor !== '0');
  const drains = await observer.zcard(`${prefix}:q:drains`);
  const observedRuns = {};
  for (const op of ops.filter((o) => o.kind === 'run')) {
    let run;
    try {
      run = await monitor.runs.get(op.runId);
    } catch {
      observedRuns[op.runId] = null;
      continue;
    }
    const log = await monitor.events.list({
      runId: op.runId,
      pagination: { limit: 1000 },
    });
    const has = (type) => log.data.some((e) => e.eventType === type);
    const wait = log.data.find((e) => e.eventType === 'wait_created');
    let timerDue;
    if (wait && !has('wait_completed')) {
      const mid = await observer.get(
        `${prefix}:q:idem:wait:${op.runId}:wait_1`
      );
      const score = mid && (await observer.zscore(`${prefix}:q:due`, mid));
      timerDue = score ? Number(score) : undefined;
    }
    const hook = await monitor.hooks
      .getByToken(`soaktok-${op.runId}`)
      .catch(() => undefined);
    observedRuns[op.runId] = {
      status: run.status,
      waiting:
        wait && !has('wait_completed')
          ? 'timer'
          : has('hook_created') && !has('hook_received')
            ? 'hook'
            : null,
      timerDue,
      hookPresent: hook !== undefined && hook !== null,
      hookReceived: has('hook_received'),
    };
  }
  const observedStreams = {};
  for (const name of streams.keys()) {
    const chunks = [];
    let page;
    let next;
    do {
      page = await monitor.streams.getChunks(holder.runId, name, {
        limit: 500,
        ...(next && { cursor: next }),
      });
      chunks.push(...page.data.map((c) => digest(Buffer.from(c.data))));
      next = page.cursor;
    } while (page.hasMore);
    observedStreams[name] = { chunks, done: page.done };
  }
  const parkedPage = await monitor.listParkedMessages({ limit: 100 });
  const parked = parkedPage.messages.map((m) => ({
    messageId: m.messageId,
    reason: m.reason,
  }));

  // -- Injected faults (to prove the checks bite) -----------------------------
  const injected = options['inject-fault'];
  if (injected === 'unknown-outcome') {
    const victim = ops.find(
      (o) => o.kind === 'task' && o.outcome === 'accepted'
    );
    if (victim) delete victim.outcome;
  } else if (injected === 'stream-digest') {
    const victim = ops.find(
      (o) => o.kind === 'chunk' && o.outcome === 'accepted'
    );
    if (victim) victim.digest = `${victim.digest.slice(0, 15)}x`;
  } else if (injected === 'lost-delivery') {
    const victim = ops.find(
      (o) => o.kind === 'task' && o.outcome === 'accepted'
    );
    for (const [inv, d] of deliveries) {
      if (victim && d.mid === victim.mid) deliveries.delete(inv);
    }
  }

  // -- Reconcile and check ------------------------------------------------
  const result = reconcile({
    ops,
    deliveries: [...deliveries.values()],
    observed: {
      now,
      settled: finalDrain.ok,
      messages,
      runs: observedRuns,
      streams: observedStreams,
    },
    faults,
  });
  const unexplainedLeftover = leftover.filter(
    (mid) => !timersExpected.has(mid) || !(messages[mid].score > now)
  );
  const byProgram = {};
  for (const op of ops.filter((o) => o.kind === 'run')) {
    byProgram[op.program] ??= { started: 0, complete: 0, refused: 0 };
    const entry = byProgram[op.program];
    entry.started += 1;
    if (result.classes[op.id] === 'complete') entry.complete += 1;
    if (result.classes[op.id] === 'refused') entry.refused += 1;
  }
  const spanned = [...runs]
    .filter(
      ([id, r]) =>
        r.build === 'soak-a' && completedBy.get(id)?.build === 'soak-b'
    )
    .map(([id]) => id);
  const timersAcrossBuilds = [...armedBy].filter(
    ([id, b]) => b === 'soak-a' && completedBy.get(id)?.build === 'soak-b'
  ).length;
  // Messages a killed worker held that another delivery then completed.
  const killed = new Set(
    faults.filter((f) => f.kind === 'kill').map((f) => f.worker)
  );
  const redeliveredAfterKill = [
    ...groupBy([...deliveries.values()], (d) => d.mid),
  ].filter(([, list]) =>
    list.some(
      (d) =>
        d.result === undefined &&
        killed.has(d.worker) &&
        list.some((n) => n.enteredAt > d.enteredAt && n.result === 'ok')
    )
  ).length;
  const maxOf = (field) =>
    Math.max(0, ...samples.map((s) => s[field] ?? 0).filter(Number.isFinite));
  const evicted = maxOf('evictedKeys');
  // Wakes with a receipt that no delivery ever carried: the run gate
  // folded them into another delivery of their run.
  const coalesced = ops.filter(
    (o) => o.kind === 'wake' && o.mid && result.classes[o.id] === 'covered'
  ).length;
  const replicaState = replica
    ? await (async () => {
        await observer.call('WAIT', '1', '5000');
        const p = infoOf(await observer.info('replication'));
        const r = infoOf(await replica.client.info('replication'));
        return {
          primaryOffset: Number(p.master_repl_offset),
          replicaOffset: Number(r.master_repl_offset),
          linkUp: r.master_link_status === 'up',
        };
      })()
    : null;
  const checks = {
    ledgerAccounted: result.failures.length === 0,
    drained: finalDrain.ok,
    noLeakedMessages: unexplainedLeftover.length === 0,
    noGatesLeft: gates.length === 0 && drains === 0,
    noParked: parked.length === 0,
    noEvictions: evicted === 0,
    noevictionPolicy: samples.every((s) => s.evictionPolicy === 'safe'),
    reconnects: coverage.drops > 0,
    churn:
      coverage.kills > 0 &&
      coverage.killedWithDelivery > 0 &&
      redeliveredAfterKill > 0,
    gateCoalescing: coalesced > 0,
    buildsSpanned:
      coverage.switched && spanned.length > 0 && timersAcrossBuilds > 0,
    pressureReached: coverage.pressureReached,
    recoveredAfterPressure:
      coverage.probe?.accepted === true &&
      coverage.probe.recoveredMs !== null &&
      coverage.probe.workersReady === true,
    everyProgramCompleted: ['plain', 'step', 'sleep', 'hook', 'slow'].every(
      (p) => byProgram[p]?.complete > 0
    ),
    producerFinished: unfinishedProducer === 0,
    ...(replicaState && {
      replicaCaughtUp:
        replicaState.linkUp &&
        replicaState.primaryOffset === replicaState.replicaOffset,
    }),
  };
  const latencies = [...completedBy]
    .filter(([id]) => ['plain', 'step'].includes(runs.get(id)?.program))
    .map(([id, c]) => c.at - runs.get(id).startedAt);
  const memory = samples.map((s) => s.usedMemoryBytes).filter(Boolean);
  const accepted = ops.filter(
    (o) =>
      o.outcome === 'accepted' || o.sends?.some((s) => s.outcome === 'accepted')
  ).length;
  const scripts = [...scriptTimes]
    .map(([name, t]) => ({
      script: name,
      calls: t.count,
      meanMs: +(t.sum / t.count).toFixed(3),
      maxMs: +t.max.toFixed(3),
    }))
    .sort((a, b) => b.maxMs - a.maxMs)
    .slice(0, 8);
  return {
    report: {
      ok: Object.values(checks).every(Boolean),
      checks,
      profile: options.profile,
      seed,
      settings: {
        ...profile,
        leaseMs: LEASE_MS,
        settleWindowMs: SETTLE_WINDOW_MS,
        rerunGapMs: RERUN_GAP_MS,
      },
      injectedFault: injected ?? null,
      environment: {
        node: process.version,
        platform: `${process.platform}-${process.arch}`,
        redis: primary.version,
        redisServer: primary.binary,
        replica: replica ? replica.version : null,
      },
      package: packageEvidence(),
      timings: { workloadMs, drainMs, drainBoundMs: profile.drainMs },
      drain: finalDrain,
      ledger: {
        operations: ops.length,
        accepted,
        deliveries: deliveries.size,
        faults: faults.length,
        totals: result.totals,
        retries: result.retries,
        failures: result.failures.slice(0, 50),
        failureCount: result.failures.length,
        byProgram,
      },
      coverage: {
        ...coverage,
        spannedRuns: spanned.length,
        timersAcrossBuilds,
        coalescedWakes: coalesced,
        refusedByKind: Object.fromEntries(
          [
            ...groupBy(
              ops.filter((o) => o.outcome === 'refused'),
              (o) => o.kind
            ),
          ].map(([kind, list]) => [kind, list.length])
        ),
        redeliveredAfterKill,
        refusals: notes.refusals,
      },
      signals: {
        throughputAcceptedPerSec: +((accepted / workloadMs) * 1000).toFixed(1),
        runsCompletedPerSec: +((completedBy.size / workloadMs) * 1000).toFixed(
          1
        ),
        runLatencyMs: {
          p50: percentile(latencies, 50),
          p95: percentile(latencies, 95),
          p99: percentile(latencies, 99),
        },
        producerCallMs: {
          p50: percentile(callLatency, 50),
          p99: percentile(callLatency, 99),
        },
        oldestEligibleAgeMaxMs: maxOf('oldestEligibleAgeMs'),
        inflightMax: maxOf('inflight'),
        expiredLeasesMax: maxOf('expiredLeases'),
        memoryBytes: {
          first: memory[0] ?? null,
          peak: memory.length ? Math.max(...memory) : null,
          last: memory.at(-1) ?? null,
        },
        evictedKeys: evicted,
        replicaLagSecondsMax: replica
          ? maxOf('replicaLagSeconds')
          : 'standalone',
        replication: replicaState,
        scriptTime: scripts,
        counters: Object.fromEntries(
          [...counters].filter(
            ([name]) =>
              name.startsWith('queue.lease_losses') ||
              name.startsWith('queue.parks') ||
              name.startsWith('queue.retries') ||
              name.startsWith('queue.reruns') ||
              name.startsWith('queue.renewal_failures') ||
              name.startsWith('recovery.recovered') ||
              name.startsWith('queue.drain_timeouts')
          )
        ),
        parkedReasons: Object.groupBy(parked, (p) => p.reason),
        workerWarnings: notes.warnings,
      },
      samples: samples.length,
    },
    ledgerOut,
    outDir,
  };
}

async function main(options) {
  if (!PROFILES[options.profile]) {
    console.error(`Unknown profile ${options.profile}: smoke or long`);
    return 2;
  }
  if (!fs.existsSync(path.join(DIST, 'index.js'))) {
    console.error(`${DIST}/index.js is missing: run pnpm build first`);
    return 2;
  }
  ({ Redis } = await import('ioredis'));
  sdk = await import('@workflow/world');
  World = await import(pathToFileURL(path.join(DIST, 'index.js')).href);
  const owned = new Owned();
  const stop = () => owned.cleanup().finally(() => process.exit(130));
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
  const profile = PROFILES[options.profile];
  const boundMs =
    (options.duration ? options.duration * 1000 : profile.durationMs) +
    profile.drainMs +
    180_000;
  let outcome;
  try {
    outcome = await Promise.race([
      soak(options, owned),
      sleep(boundMs).then(() => {
        throw Object.assign(new Error('the soak exceeded its bound'), {
          category: 'timeout',
        });
      }),
    ]);
  } catch (error) {
    const cleanup = await owned.cleanup();
    console.log(
      JSON.stringify({
        event: 'soak.failed',
        category: error.category ?? error.name ?? 'error',
        cleanup,
      })
    );
    return 1;
  }
  const { report, ledgerOut, outDir } = outcome;
  report.cleanup = await owned.cleanup();
  report.checks.cleanedUp =
    report.cleanup.survivors.length === 0 &&
    report.cleanup.portsStillOpen.length === 0 &&
    report.cleanup.directoryRemoved;
  report.ok = Object.values(report.checks).every(Boolean);
  await new Promise((resolve) => ledgerOut.end(resolve));
  const reportFile = path.join(outDir, 'report.json');
  fs.writeFileSync(reportFile, `${JSON.stringify(report, null, 2)}\n`);
  console.log(
    JSON.stringify({
      event: `soak.${report.ok ? 'passed' : 'failed'}`,
      profile: report.profile,
      seed: report.seed,
      redis: report.environment.redis,
      timings: report.timings,
      ledger: {
        operations: report.ledger.operations,
        accepted: report.ledger.accepted,
        totals: report.ledger.totals,
        failures: report.ledger.failureCount,
      },
      failedChecks: Object.entries(report.checks)
        .filter(([, ok]) => !ok)
        .map(([name]) => name),
      report: reportFile,
      ledgerFile: path.join(outDir, 'ledger.jsonl'),
    })
  );
  return report.ok ? 0 : 1;
}

if (process.argv[1] === SCRIPT) {
  // Nothing inherited may name a Redis or a delivery target.
  for (const name of Object.keys(process.env)) {
    if (/^(WORKFLOW_|REDIS_)/.test(name) || name === 'PORT') {
      delete process.env[name];
    }
  }
  process.env.WORKFLOW_REDIS_URL = REFUSED_URL;
  process.env.REDIS_URL = REFUSED_URL;
  const { values } = parseArgs({
    options: {
      profile: { type: 'string', default: 'smoke' },
      seed: { type: 'string' },
      duration: { type: 'string' },
      out: { type: 'string' },
      'inject-fault': { type: 'string' },
      'internal-worker': { type: 'boolean', default: false },
      url: { type: 'string' },
      help: { type: 'boolean', default: false },
    },
    strict: true,
  });
  if (values.help) {
    console.log(
      'Usage: node scripts/redis-soak.mjs [--profile smoke|long] [--seed n] [--duration seconds] [--out dir] [--inject-fault unknown-outcome|stream-digest|lost-delivery]'
    );
    process.exit(0);
  }
  if (values.url !== undefined) {
    console.error('The soak starts its own Redis and accepts no endpoint');
    process.exit(2);
  }
  if (
    values['inject-fault'] !== undefined &&
    !['unknown-outcome', 'stream-digest', 'lost-delivery'].includes(
      values['inject-fault']
    )
  ) {
    console.error('Unknown --inject-fault');
    process.exit(2);
  }
  if (values.seed !== undefined && !/^\d{1,9}$/.test(values.seed)) {
    console.error('--seed must be a nonnegative integer');
    process.exit(2);
  }
  if (
    values.duration !== undefined &&
    !(/^\d+$/.test(values.duration) && Number(values.duration) >= 5)
  ) {
    console.error('--duration must be a whole number of seconds, at least 5');
    process.exit(2);
  }
  if (values['internal-worker']) await runWorker();
  else {
    const code = await main({
      ...values,
      seed: values.seed === undefined ? undefined : Number(values.seed),
      duration:
        values.duration === undefined ? undefined : Number(values.duration),
    });
    process.exit(code);
  }
}
