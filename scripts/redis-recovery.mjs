#!/usr/bin/env node
/**
 * Redis recovery drill for this World (see docs/redis-recovery.md).
 *
 *   pnpm build
 *   node scripts/redis-recovery.mjs --scenario all
 *   node scripts/redis-recovery.mjs --scenario promotion
 *
 * Scenarios, each with its own disposable Redis processes:
 *
 * - `restart`: queued, leased and delayed messages, a waiting hook, a wait,
 *   a rate decision and a binary stream on a primary with AOF
 *   `appendfsync always`. The primary is killed with SIGKILL and restarted
 *   from its AOF with a cold script cache. Every acknowledged write must
 *   survive, byte for byte, and every message must be delivered once.
 * - `restore`: a consistent RDB backup (BGSAVE), a known later suffix of
 *   writes, then a restore into a fresh instance. The restored state must
 *   equal the backup point exactly and miss exactly the suffix, including
 *   the rate reservation the suffix made (an extra admission follows).
 * - `promotion`: a replica deliberately cut off from its primary, a rate
 *   slot reserved on the primary only, the primary killed and the stale
 *   replica promoted: a second call is admitted inside the minute. A
 *   caught-up control replica must keep the reservation and refuse it.
 * - `teardown`: an intentional failure inside a fixture; every owned
 *   process must be gone and every temporary directory removed.
 *
 * Safety rules (the drill stops instead of guessing):
 *
 * - Only `redis-server` children this process starts, on 127.0.0.1, on
 *   fresh ports, each in its own temporary directory. Before every fault
 *   the server's `INFO server` process id, port and `CONFIG GET dir` must
 *   match the child. No URL, host or port can be passed in, and every
 *   inherited `WORKFLOW_*`, `REDIS_*` and `PORT` setting is removed and
 *   replaced by a refused loopback address, so an ambient endpoint cannot
 *   be used by accident.
 * - Only owned processes are signalled. Everything is stopped and removed
 *   on success, on failure and on SIGINT/SIGTERM.
 * - Output carries versions, settings, offsets, ids, timings and result
 *   categories; never payloads or credentials.
 *
 * Needs `dist/` (run `pnpm build`) and `redis-server` on PATH (7.0 or
 * later). Exit code 0 only when every selected scenario passed.
 */
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { packageEvidence } from './redis-soak.mjs';

const SCRIPT = fileURLToPath(import.meta.url);
const ROOT = path.resolve(path.dirname(SCRIPT), '..');
const DIST = path.join(ROOT, 'dist', 'index.js');
const SCENARIOS = ['restart', 'restore', 'promotion', 'teardown'];
/** A loopback port nothing listens on: any ambient use fails loudly. */
const REFUSED_URL = 'redis://127.0.0.1:1';
const LEASE_MS = 3000;
const RATE_PERIOD_MS = 60_000;
const SCENARIO_TIMEOUT_MS = 120_000;
const WORKFLOW_QUEUE = '__wkf_workflow_drill';
const LEASE_QUEUE = '__lease_wkf_workflow_drill';
const LEASE_PREFIX = '__lease_wkf_workflow_';

// ---------------------------------------------------------------------------
// Environment: nothing inherited may name a Redis or a delivery target.

const scrubbed = [];
for (const name of Object.keys(process.env)) {
  if (/^(WORKFLOW_|REDIS_)/.test(name) || name === 'PORT') {
    scrubbed.push(name);
    delete process.env[name];
  }
}
process.env.WORKFLOW_REDIS_URL = REFUSED_URL;
process.env.REDIS_URL = REFUSED_URL;

// ---------------------------------------------------------------------------
// Arguments

const { values: args } = parseArgs({
  options: {
    scenario: { type: 'string', default: 'all' },
    'inject-failure': { type: 'string' },
    'internal-holder': { type: 'boolean', default: false },
    url: { type: 'string' },
    prefix: { type: 'string' },
    help: { type: 'boolean', default: false },
  },
  strict: true,
});

if (args.help) {
  console.log(
    `Usage: node scripts/redis-recovery.mjs [--scenario ${[...SCENARIOS, 'all'].join('|')}] [--inject-failure <scenario>]`
  );
  process.exit(0);
}

// ---------------------------------------------------------------------------
// Reporting

function report(event, fields = {}) {
  console.log(
    JSON.stringify({ at: new Date().toISOString(), event, ...fields })
  );
}

function fail(category, message) {
  const error = new Error(message);
  error.category = category;
  error.drillMessage = message;
  throw error;
}

function expect(condition, category, message) {
  if (!condition) fail(category, message);
}

const digest = (bytes) =>
  createHash('sha256').update(bytes).digest('hex').slice(0, 16);

// ---------------------------------------------------------------------------
// Owned processes and directories

/** Every child pid this process started, across all fixtures. */
const allChildren = new Set();
const fixtures = new Set();

class Fixture {
  constructor(name) {
    this.name = name;
    this.root = fs.mkdtempSync(path.join(os.tmpdir(), `redis-drill-${name}-`));
    this.children = [];
    this.processFailure = Promise.withResolvers();
    this.processFailure.promise.catch(() => {});
    this.clients = [];
    this.worlds = [];
    this.servers = [];
    this.sockets = [];
    fixtures.add(this);
  }

  checkOpen() {
    expect(!this.cleaning, 'cleanup', 'fixture has stopped');
  }

  dir(label) {
    this.checkOpen();
    const dir = path.join(this.root, label);
    fs.mkdirSync(dir, { recursive: true });
    return fs.realpathSync(dir);
  }

  track(child) {
    // Failed spawns may have no PID. Listen before inspecting the child,
    // including for later IPC and signal failures.
    child.on('error', () => {
      this.processFailed = true;
      this.processFailure.reject(
        Object.assign(new Error('Child process failed'), {
          category: 'process',
        })
      );
    });
    expect(
      Number.isInteger(child.pid) && child.pid > 0,
      'process',
      'Child did not start'
    );
    this.children.push(child);
    allChildren.add(child.pid);
    return child;
  }

  /** Stops everything this fixture owns; returns what it verified. */
  cleanup() {
    this.cleaning ??= this.dispose().finally(() => fixtures.delete(this));
    return this.cleaning;
  }

  async dispose() {
    for (const world of this.worlds.splice(0)) {
      await Promise.race([world.close().catch(() => {}), sleep(5000)]);
    }
    for (const client of this.clients.splice(0)) client.disconnect();
    for (const server of this.sockets.splice(0)) server.close();
    for (const child of this.children) {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
      }
    }
    await Promise.all(this.children.map((child) => exited(child, 5000)));
    const survivors = this.children
      .filter((child) => isAlive(child.pid))
      .map((child) => child.pid);
    const ports = [];
    for (const server of this.servers) {
      if (await accepts(server.port)) ports.push(server.port);
    }
    fs.rmSync(this.root, { recursive: true, force: true });
    const verified = {
      processes: this.children.length,
      processFailed: this.processFailed ?? false,
      survivors,
      portsStillOpen: ports,
      directoryRemoved: !fs.existsSync(this.root),
    };
    return verified;
  }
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

/** An owned listener that drops every connection: a dead primary. */
async function blackhole(fx) {
  fx.checkOpen();
  const server = net.createServer((socket) => socket.destroy());
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  if (fx.cleaning) server.close();
  fx.checkOpen();
  fx.sockets.push(server);
  return server.address().port;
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

// ---------------------------------------------------------------------------
// Redis servers

let Redis;
let World;

function rawClient(fx, port) {
  fx?.checkOpen();
  const client = new Redis({
    host: '127.0.0.1',
    port,
    lazyConnect: true,
    maxRetriesPerRequest: 0,
    enableOfflineQueue: false,
    retryStrategy: () => null,
  });
  client.on('error', () => {});
  fx?.clients.push(client);
  return client;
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

async function info(client, section) {
  return infoOf(await client.info(section));
}

/**
 * Starts an owned `redis-server` on loopback in `dir`, waits until it has
 * loaded its data, and proves it is that child.
 */
async function startRedis(fx, { name, dir, port, extra = [] }) {
  const binary = onPath('redis-server');
  expect(binary, 'environment', 'redis-server is not on PATH');
  port ??= await freePort();
  fx.checkOpen();
  const argv = [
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
    'always',
    ...extra,
  ];
  const child = fx.track(
    spawn(binary, argv, { cwd: dir, stdio: 'ignore', env: { PATH: '' } })
  );
  const server = { name, dir, port, child, binary };
  fx.servers.push(server);
  const deadline = Date.now() + 20_000;
  for (;;) {
    expect(
      child.exitCode === null && child.signalCode === null,
      'process',
      `${name}: redis-server exited during start (see its log)`
    );
    const client = rawClient(fx, port);
    try {
      await client.connect();
      const persistence = await info(client, 'persistence');
      if (persistence.loading === '0') {
        server.client = client;
        break;
      }
    } catch {}
    client.disconnect();
    expect(Date.now() < deadline, 'timeout', `${name}: never became ready`);
    await sleep(50);
  }
  await assertOwned(server);
  const details = await info(server.client, 'server');
  const config = await server.client.config('GET', 'append*');
  server.version = details.redis_version;
  report('server.started', {
    fixture: fx.name,
    server: name,
    pid: child.pid,
    port,
    version: details.redis_version,
    runId: details.run_id,
    executable: binary,
    persistence: Object.fromEntries(pairs(config)),
  });
  return server;
}

function pairs(flat) {
  const out = [];
  for (let i = 0; i < flat.length; i += 2) out.push([flat[i], flat[i + 1]]);
  return out;
}

/** The server answering on `server.port` is our child, in our directory. */
async function assertOwned(server) {
  const { child } = server;
  expect(
    child.exitCode === null && child.signalCode === null,
    'ownership',
    `${server.name}: owned child is not running`
  );
  await verifyIdentity(server, child.pid);
}

async function verifyIdentity(server, pid) {
  const details = await info(server.client, 'server');
  const [, dir] = await server.client.config('GET', 'dir');
  const [, bind] = await server.client.config('GET', 'bind');
  expect(
    Number(details.process_id) === pid &&
      Number(details.tcp_port) === server.port &&
      fs.realpathSync(dir) === server.dir &&
      bind === '127.0.0.1',
    'ownership',
    `${server.name}: the server on port ${server.port} is not the owned child (pid ${details.process_id} vs ${pid}); refusing to touch it`
  );
}

async function killRedis(server) {
  await assertOwned(server);
  server.client.disconnect();
  server.child.kill('SIGKILL');
  expect(
    await exited(server.child, 5000),
    'process',
    `${server.name}: did not exit after SIGKILL`
  );
}

/** Polls `read` until `ready(value)`, or fails with `message`. */
async function until(read, ready, message, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let value;
  for (;;) {
    try {
      value = await read();
      if (ready(value)) return value;
    } catch {
      // Transient connection errors are expected during recovery.
    }
    if (Date.now() > deadline) {
      fail('timeout', message);
    }
    await sleep(25);
  }
}

/**
 * Every key under `prefix` with its type and a digest of its logical,
 * binary-safe contents. `DUMP` is not used: its encoding can differ after
 * an AOF replay or RDB load while the contents are equal.
 */
async function rawState(client, prefix) {
  const state = new Map();
  let cursor = '0';
  do {
    const [next, keys] = await client.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      1000
    );
    cursor = next;
    for (const key of keys) {
      const value = await logicalValue(client, key);
      if (value !== undefined) state.set(key, value);
    }
  } while (cursor !== '0');
  return state;
}

async function logicalValue(client, key) {
  const type = await client.type(key);
  const hex = (items) => items.map((item) => Buffer.from(item).toString('hex'));
  const pairsOf = (flat) => {
    const out = [];
    for (let i = 0; i < flat.length; i += 2) {
      out.push(`${Buffer.from(flat[i]).toString('hex')}=${flat[i + 1]}`);
    }
    return out;
  };
  let body;
  switch (type) {
    case 'none':
      return undefined;
    case 'string':
      body = [Buffer.from(await client.getBuffer(key)).toString('hex')];
      break;
    case 'hash': {
      const flat = await client.hgetallBuffer(key);
      body = Object.entries(flat)
        .map(
          ([field, value]) => `${field}=${Buffer.from(value).toString('hex')}`
        )
        .sort();
      break;
    }
    case 'set':
      body = hex(await client.smembersBuffer(key)).sort();
      break;
    case 'zset':
      body = pairsOf(await client.zrangeBuffer(key, 0, -1, 'WITHSCORES'));
      break;
    case 'list':
      body = hex(await client.lrangeBuffer(key, 0, -1));
      break;
    default:
      fail('environment', `unexpected key type ${type} under the prefix`);
  }
  return `${type}:${digest(body.join('\n'))}`;
}

function stateDiff(before, after) {
  const missing = [...before.keys()].filter((key) => !after.has(key));
  const added = [...after.keys()].filter((key) => !before.has(key));
  const changed = [...before.keys()].filter(
    (key) => after.has(key) && after.get(key) !== before.get(key)
  );
  // Key names may include hook tokens. Only digests may reach reports.
  return {
    missing: missing.map((key) => digest(key)),
    added: added.map((key) => digest(key)),
    changed: changed.map((key) => digest(key)),
  };
}

const sameState = (diff) =>
  diff.missing.length === 0 &&
  diff.added.length === 0 &&
  diff.changed.length === 0;

// ---------------------------------------------------------------------------
// The World, through the built package only

let sdk;

function openWorld(fx, port, prefix, options = {}) {
  fx.checkOpen();
  const world = World.createWorld({
    url: `redis://127.0.0.1:${port}`,
    keyPrefix: prefix,
    skipWorkers: true,
    pollIntervalMs: 50,
    visibilityTimeoutMs: LEASE_MS,
    recoveryIntervalMs: 0,
    recoveryGraceMs: 3_600_000,
    ...options,
  });
  fx.worlds.push(world);
  return world;
}

async function closeWorld(fx, world) {
  fx.worlds.splice(fx.worlds.indexOf(world), 1);
  await world.close();
}

const encode = (value) => new TextEncoder().encode(JSON.stringify(value));

/** An in-band write carrying the run's current fence count. */
async function inBand(world, runId, data) {
  const page = await world.events.list({ runId });
  return world.events.create(
    runId,
    { specVersion: sdk.SPEC_VERSION_RATE_LIMITS, ...data },
    { inBand: true, expectedSeqInBand: page.snapshot?.seqInBand }
  );
}

async function createRun(world, label) {
  const created = await world.events.create('', {
    eventType: 'run_created',
    specVersion: sdk.SPEC_VERSION_RATE_LIMITS,
    eventData: {
      deploymentId: 'dpl_drill',
      workflowName: `drill_${label}`,
      input: encode([label]),
    },
  });
  const runId = created.event?.runId;
  expect(runId, 'world', 'run_created returned no run');
  await inBand(world, runId, { eventType: 'run_started' });
  return runId;
}

let rateCalls = 0;
/** One `rate_created` for a one-per-minute key; returns the decision. */
async function rateCall(world, runId, key) {
  const correlationId = `rate_${String(++rateCalls).padStart(26, '0')}`;
  const result = await inBand(world, runId, {
    eventType: 'rate_created',
    correlationId,
    eventData: {
      key,
      limit: 1,
      periodMs: RATE_PERIOD_MS,
      expiresAt: new Date(Date.now() + 10 * 60_000),
      creatorMessageId: 'msg_drill',
    },
  });
  const event = result.event;
  expect(event, 'world', 'rate_created committed nothing');
  return {
    type: event.eventType,
    eventId: event.eventId,
    acquireAt: event.eventData?.acquireAt?.getTime(),
    ackAt: Date.now(),
  };
}

/** A run's log as the World returns it: ids, types and fence counts. */
async function logOf(world, runId) {
  const page = await world.events.list({ runId, pagination: { limit: 1000 } });
  return {
    eventIds: page.data.map((e) => e.eventId),
    types: page.data.map((e) => e.eventType),
    snapshot: page.snapshot,
  };
}

const sameLog = (a, b) => JSON.stringify(a) === JSON.stringify(b);

async function streamOf(world, runId, name) {
  const page = await world.streams.getChunks(runId, name, { limit: 1000 });
  return {
    chunks: page.data.map((chunk) => digest(Buffer.from(chunk.data))),
    done: page.done,
  };
}

/** A consumer World recording every delivery of the drill's queues. */
function consumer(fx, port, prefix) {
  const world = openWorld(fx, port, prefix, { skipWorkers: false });
  const deliveries = [];
  for (const queuePrefix of ['__wkf_workflow_', LEASE_PREFIX]) {
    world.registerHandler(
      queuePrefix,
      world.createQueueHandler(queuePrefix, async (body, meta) => {
        deliveries.push({
          messageId: meta.messageId,
          queueName: meta.queueName,
          digest: digest(JSON.stringify(body)),
          at: Date.now(),
        });
      })
    );
  }
  return { world, deliveries };
}

// ---------------------------------------------------------------------------
// The lease holder: a worker process that claims one message and
// never answers, then is killed, leaving a live lease in Redis.

async function runHolder() {
  if (!process.connected) {
    console.error('The lease holder requires the drill parent');
    process.exit(2);
  }
  process.once('disconnect', () => process.exit(1));
  const [{ port, prefix, pid, dir }] = await once(process, 'message');
  if (
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    !prefix?.startsWith('drill:')
  ) {
    process.exit(2);
  }
  // No caller-supplied endpoint. Recheck the parent's server before
  // starting a consumer, which can write as soon as it connects.
  ({ Redis } = await import('ioredis'));
  const client = rawClient(null, port);
  try {
    await client.connect();
    await verifyIdentity({ client, port, dir, name: 'holder' }, pid);
  } finally {
    client.disconnect();
  }
  World = await import(pathToFileURL(DIST).href);
  const world = World.createWorld({
    url: `redis://127.0.0.1:${port}`,
    keyPrefix: prefix,
    skipWorkers: false,
    workerConcurrency: 1,
    pollIntervalMs: 50,
    visibilityTimeoutMs: LEASE_MS,
    recoveryIntervalMs: 0,
    recoveryGraceMs: 3_600_000,
  });
  world.registerHandler(
    LEASE_PREFIX,
    world.createQueueHandler(LEASE_PREFIX, async (_body, meta) => {
      console.log(JSON.stringify({ holder: 'leased', id: meta.messageId }));
      await new Promise(() => {});
    })
  );
  await world.start();
  console.log(JSON.stringify({ holder: 'ready' }));
  await new Promise(() => {});
}

function spawnHolder(fx, server, prefix) {
  fx.checkOpen();
  const child = fx.track(
    spawn(process.execPath, [SCRIPT, '--internal-holder'], {
      stdio: ['ignore', 'pipe', 'inherit', 'ipc'],
      env: {
        PATH: process.env.PATH,
        WORKFLOW_REDIS_URL: REFUSED_URL,
        REDIS_URL: REFUSED_URL,
      },
    })
  );
  child.send({
    port: server.port,
    prefix,
    pid: server.child.pid,
    dir: server.dir,
  });
  const lines = [];
  let buffer = '';
  child.stdout.on('data', (data) => {
    buffer += data;
    let at = buffer.indexOf('\n');
    while (at >= 0) {
      const line = buffer.slice(0, at);
      buffer = buffer.slice(at + 1);
      try {
        lines.push(JSON.parse(line));
      } catch {}
      at = buffer.indexOf('\n');
    }
  });
  const waitFor = (match, message) =>
    Promise.race([
      fx.processFailure.promise,
      until(() => lines.find(match), Boolean, `holder: ${message}`, 15_000),
    ]);
  return { child, waitFor };
}

// ---------------------------------------------------------------------------
// Persist the same message-to-wait link and timer key used by the runtime.
async function scheduleWait(world, runId, label, delaySeconds) {
  const queue = `${WORKFLOW_QUEUE}_${label}`;
  const body = { runId, runSpecVersion: sdk.SPEC_VERSION_RATE_LIMITS };
  const queued = await world.queue(queue, body);
  const waitId = `wait_${randomBytes(8).toString('hex')}`;
  const resumeAt = new Date(Date.now() + delaySeconds * 1000);
  const idempotencyKey = `wait:${runId}:${waitId}`;
  const timer = await world.queue(queue, body, {
    delaySeconds,
    idempotencyKey,
  });
  await inBand(world, runId, {
    eventType: 'wait_created',
    correlationId: waitId,
    eventData: { resumeAt, creatorMessageId: queued.messageId },
  });
  return { queued, timer, waitId, resumeAt, idempotencyKey, body, queue };
}

async function checkWait(world, client, prefix, wait) {
  const { queued, timer, waitId, resumeAt, idempotencyKey, body, queue } = wait;
  const { runId } = body;
  const events = await world.events.list({ runId });
  const created = events.data.find(
    (e) => e.eventType === 'wait_created' && e.correlationId === waitId
  );
  const message = await client.hgetall(`${prefix}:q:msg:${timer.messageId}`);
  const score = await client.zscore(`${prefix}:q:due`, timer.messageId);
  expect(
    created?.runId === runId &&
      created.eventData.creatorMessageId === queued.messageId &&
      +new Date(created.eventData.resumeAt) === +resumeAt &&
      message.runId === runId &&
      message.queue === queue &&
      message.idem === idempotencyKey &&
      (await client.get(`${prefix}:q:idem:${idempotencyKey}`)) ===
        timer.messageId &&
      score !== null &&
      Number(score) >= +resumeAt - 50 &&
      Number(score) > Date.now(),
    'ledger',
    'wait creator, run, timer ownership or due time changed'
  );
  return score;
}

// ---------------------------------------------------------------------------
// Scenario: restart from an intact AOF

async function restart(fx, inject) {
  const dir = fx.dir('primary');
  let primary = await startRedis(fx, { name: 'primary', dir });
  const prefix = `drill:restart:${randomBytes(6).toString('hex')}`;
  const writer = openWorld(fx, primary.port, prefix);
  const holder = spawnHolder(fx, primary, prefix);
  await holder.waitFor((l) => l.holder === 'ready', 'never became ready');
  if (inject) fail('injected', 'intentional fixture failure (restart)');

  // The workload, and an independent ledger of what each call returned.
  const runId = await createRun(writer, 'restart');
  const token = `tok-${randomBytes(8).toString('hex')}`;
  const hookId = `hook_${randomBytes(8).toString('hex')}`;
  const hook = await inBand(writer, runId, {
    eventType: 'hook_created',
    correlationId: hookId,
    eventData: { token },
  });
  expect(hook.event?.eventType === 'hook_created', 'world', 'hook refused');
  const rateKey = `restart-${randomBytes(4).toString('hex')}`;
  const first = await rateCall(writer, runId, rateKey);
  expect(first.type === 'rate_acquired', 'world', 'idle key not admitted');
  const binary = new Uint8Array(512);
  for (let i = 0; i < binary.length; i++) binary[i] = i % 256;
  const chunks = [binary, randomBytes(257)];
  const stream = 'drill-binary';
  await writer.streams.write(runId, stream, chunks[0]);
  await writer.streams.write(runId, stream, chunks[1]);
  await writer.streams.close(runId, stream);
  const wait = await scheduleWait(writer, runId, 'restart', 6);
  const { queued, timer: delayed } = wait;
  const leased = await writer.queue(LEASE_QUEUE, { drill: 'leased' });
  await holder.waitFor(
    (l) => l.holder === 'leased' && l.id === leased.messageId,
    'never leased the message'
  );
  const inflight = `${prefix}:q:inflight`;
  const due = `${prefix}:q:due`;
  expect(
    (await primary.client.zscore(inflight, leased.messageId)) !== null,
    'precondition',
    'message is not leased'
  );
  // The worker dies holding the lease.
  holder.child.kill('SIGKILL');
  expect(
    (await exited(holder.child, 5000)) && holder.child.signalCode === 'SIGKILL',
    'process',
    'holder did not die under its lease'
  );

  const ledger = {
    log: await logOf(writer, runId),
    hook: { token, hookId },
    rate: first,
    stream: {
      chunks: chunks.map((c) => digest(Buffer.from(c))),
      done: true,
    },
    messages: {
      [queued.messageId]: digest(JSON.stringify(wait.body)),
      [delayed.messageId]: digest(JSON.stringify(wait.body)),
      [leased.messageId]: digest(JSON.stringify({ drill: 'leased' })),
    },
  };
  const before = await rawState(primary.client, prefix);
  const scores = {
    delayed: await checkWait(writer, primary.client, prefix, wait),
    queued: await primary.client.zscore(due, queued.messageId),
    lease: await primary.client.zscore(inflight, leased.messageId),
  };
  const persistence = await info(primary.client, 'persistence');
  expect(
    persistence.aof_enabled === '1' &&
      persistence.aof_last_write_status === 'ok',
    'precondition',
    'AOF is not enabled and healthy before the crash'
  );
  report('restart.ledger', {
    runId,
    events: ledger.log.eventIds.length,
    snapshot: ledger.log.snapshot,
    keys: before.size,
    messages: Object.keys(ledger.messages),
    rate: first.type,
  });

  // Crash and restart the same primary from its AOF. The writer World
  // stays open: its script cache is now stale (NOSCRIPT path).
  const killedAt = Date.now();
  await killRedis(primary);
  primary = await startRedis(fx, { name: 'primary', dir, port: primary.port });
  const readyAt = Date.now();
  const memory = await info(primary.client, 'memory');
  const cachedScripts = memory.number_of_cached_scripts;
  expect(
    cachedScripts === undefined || cachedScripts === '0',
    'precondition',
    'script cache is not cold after restart'
  );
  const after = await rawState(primary.client, prefix);
  const diff = stateDiff(before, after);
  expect(
    sameState(diff),
    'ledger',
    `state changed across restart: ${JSON.stringify(diff)}`
  );
  expect(
    (await primary.client.zscore(due, delayed.messageId)) === scores.delayed &&
      (await primary.client.zscore(inflight, leased.messageId)) ===
        scores.lease,
    'ledger',
    'timer or lease scores changed'
  );

  // Through the World: the log, hook, stream and rate key.
  await until(
    () => writer.runs.get(runId),
    (run) => run?.runId === runId,
    'writer World did not reconnect',
    15_000
  );
  await checkWait(writer, primary.client, prefix, wait);
  const log = await logOf(writer, runId);
  expect(sameLog(log, ledger.log), 'ledger', 'event log changed');
  const found = await writer.hooks.getByToken(token);
  expect(found?.hookId === hookId, 'ledger', 'hook token lost');
  const streamed = await streamOf(writer, runId, stream);
  expect(sameLog(streamed, ledger.stream), 'ledger', 'stream changed');
  const second = await rateCall(writer, runId, rateKey);
  expect(
    second.type === 'rate_created' &&
      second.acquireAt >= first.acquireAt + RATE_PERIOD_MS - 1,
    'ledger',
    `rate reservation lost across restart (second call: ${second.type})`
  );

  // Replay: every message delivered once, the lease after it lapses, the
  // timer no earlier than its due time; nothing new enqueued.
  const { world: worker, deliveries } = consumer(fx, primary.port, prefix);
  await worker.start();
  await until(
    () => deliveries.length,
    (n) => n >= 3,
    'messages were not redelivered',
    20_000
  );
  await sleep(1500);
  const byId = Object.groupBy(deliveries, (d) => d.messageId);
  expect(
    deliveries.length === 3 &&
      Object.entries(ledger.messages).every(
        ([id, body]) => byId[id]?.length === 1 && byId[id][0].digest === body
      ),
    'ledger',
    `deliveries do not match the ledger: ${JSON.stringify(deliveries)}`
  );
  const leasedAt = byId[leased.messageId][0].at;
  const delayedAt = byId[delayed.messageId][0].at;
  expect(
    leasedAt >= Number(scores.lease) - 50 &&
      delayedAt >= Number(scores.delayed) - 50,
    'ledger',
    'a lease or timer fired before its time'
  );
  expect(
    (await primary.client.zcard(due)) === 0 &&
      (await primary.client.zcard(inflight)) === 0 &&
      (await primary.client.zcard(`${prefix}:q:parked`)) === 0,
    'ledger',
    'queue not drained after replay'
  );
  await closeWorld(fx, worker);
  return {
    version: primary.version,
    aof: 'appendonly yes, appendfsync always, no RDB saves',
    crashToReadyMs: readyAt - killedAt,
    cachedScriptsAfterRestart: cachedScripts ?? 'not reported',
    keysCompared: before.size,
    eventsKept: log.eventIds.length,
    snapshot: log.snapshot,
    rateAfterRestart: second.type,
    leaseRedeliveredAfterExpiryMs: leasedAt - Number(scores.lease),
    timerFiredAfterDueMs: delayedAt - Number(scores.delayed),
    deliveries: deliveries.length,
    acknowledgedLost: 0,
  };
}

// ---------------------------------------------------------------------------
// Scenario: point-in-time backup restore

async function restore(fx, inject) {
  const dir = fx.dir('primary');
  const primary = await startRedis(fx, { name: 'primary', dir });
  const prefix = `drill:restore:${randomBytes(6).toString('hex')}`;
  const writer = openWorld(fx, primary.port, prefix);
  if (inject) fail('injected', 'intentional fixture failure (restore)');

  const runId = await createRun(writer, 'restore');
  const token = `tok-${randomBytes(8).toString('hex')}`;
  await inBand(writer, runId, {
    eventType: 'hook_created',
    correlationId: `hook_${randomBytes(8).toString('hex')}`,
    eventData: { token },
  });
  const keptKey = `kept-${randomBytes(4).toString('hex')}`;
  const kept = await rateCall(writer, runId, keptKey);
  expect(kept.type === 'rate_acquired', 'world', 'idle key not admitted');
  const stream = 'drill-binary';
  const chunk1 = randomBytes(300);
  await writer.streams.write(runId, stream, chunk1);
  const wait = await scheduleWait(writer, runId, 'restore', 3600);
  const { queued, timer } = wait;
  const due = `${prefix}:q:due`;
  const timerScore = await checkWait(writer, primary.client, prefix, wait);
  const atBackup = {
    log: await logOf(writer, runId),
    stream: { chunks: [digest(chunk1)], done: false },
  };
  const backupState = await rawState(primary.client, prefix);

  // A consistent backup: BGSAVE, then wait until that save completed.
  const savesBefore = Number(
    (await info(primary.client, 'persistence')).rdb_saves ?? 0
  );
  const lastBefore = await primary.client.lastsave();
  const backupAt = Date.now();
  await primary.client.bgsave();
  await until(
    () => info(primary.client, 'persistence'),
    (p) =>
      p.rdb_bgsave_in_progress === '0' &&
      p.rdb_last_bgsave_status === 'ok' &&
      (p.rdb_saves === undefined ? true : Number(p.rdb_saves) > savesBefore),
    'BGSAVE did not complete'
  );
  expect(
    (await primary.client.lastsave()) >= lastBefore,
    'precondition',
    'LASTSAVE did not advance'
  );
  const backupDir = fx.dir('backup');
  const backupFile = path.join(backupDir, 'dump.rdb');
  fs.copyFileSync(path.join(dir, 'dump.rdb'), backupFile);
  const checksum = createHash('sha256')
    .update(fs.readFileSync(backupFile))
    .digest('hex');
  const checked = await checkRdb(fx, primary.binary, backupFile);

  // The known suffix, written after the backup point.
  const run2 = await createRun(writer, 'suffix');
  const suffixKey = `suffix-${randomBytes(4).toString('hex')}`;
  const suffixAdmit = await rateCall(writer, runId, suffixKey);
  expect(suffixAdmit.type === 'rate_acquired', 'world', 'suffix not admitted');
  const token2 = `tok-${randomBytes(8).toString('hex')}`;
  await inBand(writer, runId, {
    eventType: 'hook_created',
    correlationId: `hook_${randomBytes(8).toString('hex')}`,
    eventData: { token: token2 },
  });
  await writer.streams.write(runId, stream, randomBytes(64));
  await writer.streams.close(runId, stream);
  const suffixMsg = await writer.queue(WORKFLOW_QUEUE, { drill: 'suffix' });
  const suffix = [
    'run_created+run_started (second run)',
    'rate_acquired (suffix key)',
    'hook_created + token',
    'stream chunk + close',
    'queued message',
  ];
  await closeWorld(fx, writer);

  // The primary is lost; restore the backup into a fresh instance with
  // AOF off, verify, then turn AOF on before reopening.
  const lostAt = Date.now();
  await killRedis(primary);
  const restoreDir = fx.dir('restored');
  fs.copyFileSync(backupFile, path.join(restoreDir, 'dump.rdb'));
  const restored = await startRedis(fx, {
    name: 'restored',
    dir: restoreDir,
    extra: ['--appendonly', 'no'],
  });
  const loadedAt = Date.now();
  const state = await rawState(restored.client, prefix);
  const diff = stateDiff(backupState, state);
  expect(
    sameState(diff),
    'ledger',
    `restored state differs from the backup point: ${JSON.stringify(diff)}`
  );
  const world = openWorld(fx, restored.port, prefix);
  expect(
    sameLog(await logOf(world, runId), atBackup.log),
    'ledger',
    'restored log differs from the backup point'
  );
  expect(
    (await world.hooks.getByToken(token))?.token === token,
    'ledger',
    'hook at backup point missing'
  );
  const missingRun = await world.runs.get(run2).then(
    () => false,
    (error) => error?.name === 'WorkflowRunNotFoundError'
  );
  const missingHook = await world.hooks.getByToken(token2).then(
    (hook) => hook == null,
    (error) => error?.name === 'HookNotFoundError'
  );
  const streamed = await streamOf(world, runId, stream);
  expect(
    missingRun &&
      missingHook &&
      sameLog(streamed, atBackup.stream) &&
      (await restored.client.exists(
        `${prefix}:q:msg:${suffixMsg.messageId}`
      )) === 0 &&
      (await restored.client.zscore(due, timer.messageId)) === timerScore,
    'ledger',
    'the restored instance does not miss exactly the suffix'
  );

  await restored.client.config('SET', 'appendonly', 'yes');
  await until(
    () => info(restored.client, 'persistence'),
    (p) =>
      p.aof_enabled === '1' &&
      p.aof_rewrite_in_progress === '0' &&
      p.aof_last_bgrewrite_status === 'ok',
    'AOF did not turn on after restore'
  );
  const aofAt = Date.now();

  // The kept reservation still refuses; the lost one admits again.
  const keptAgain = await rateCall(world, runId, keptKey);
  const duplicate = await rateCall(world, runId, suffixKey);
  expect(
    keptAgain.type === 'rate_created' &&
      keptAgain.acquireAt >= kept.acquireAt + RATE_PERIOD_MS - 1,
    'ledger',
    'reservation at backup point was not kept'
  );
  expect(
    duplicate.type === 'rate_acquired' &&
      duplicate.ackAt - suffixAdmit.ackAt < RATE_PERIOD_MS,
    'ledger',
    `expected the lost suffix reservation to admit again, got ${duplicate.type}`
  );

  // Replay: the message at the backup point once; the suffix message never;
  // the timer still scheduled under its own score.
  const { world: worker, deliveries } = consumer(fx, restored.port, prefix);
  await worker.start();
  await until(
    () => deliveries.length,
    (n) => n >= 1,
    'restored message was not delivered',
    20_000
  );
  await sleep(1500);
  expect(
    deliveries.length === 1 &&
      deliveries[0].messageId === queued.messageId &&
      deliveries[0].digest === digest(JSON.stringify(wait.body)) &&
      (await checkWait(world, restored.client, prefix, wait)) === timerScore,
    'ledger',
    `replay after restore is wrong: ${JSON.stringify(deliveries)}`
  );
  await closeWorld(fx, worker);
  return {
    version: restored.version,
    backup: {
      method: 'BGSAVE (RDB), copied after completion',
      sha256: `${checksum.slice(0, 16)}…`,
      integrity: checked,
    },
    keysAtBackup: backupState.size,
    suffixGroupsLost: suffix,
    writesLost: 7,
    lossWindowMs: lostAt - backupAt,
    lostToLoadedMs: loadedAt - lostAt,
    lostToAofOnMs: aofAt - lostAt,
    keptReservation: keptAgain.type,
    lostReservation: duplicate.type,
    extraAdmissionAfterMs: duplicate.ackAt - suffixAdmit.ackAt,
    deliveries: deliveries.length,
  };
}

/** `redis-check-rdb` is `redis-server` started under that name. */
async function checkRdb(fx, binary, file) {
  const link = path.join(fx.dir('tools'), 'redis-check-rdb');
  fs.symlinkSync(binary, link);
  const child = fx.track(spawn(link, [file], { stdio: 'ignore' }));
  await exited(child, 30_000);
  expect(child.exitCode === 0, 'ledger', 'redis-check-rdb refused the backup');
  return 'redis-check-rdb OK';
}

// ---------------------------------------------------------------------------
// Scenario: promotion of a stale replica, and a caught-up control

async function promotion(fx, inject) {
  const stale = await promote(fx, 'stale', inject);
  const control = await promote(fx, 'control', false);
  return { stale, control };
}

async function promote(fx, variant, inject) {
  const primary = await startRedis(fx, {
    name: `${variant}-primary`,
    dir: fx.dir(`${variant}-primary`),
    // Sync the replica at once instead of after the default 5 s delay.
    extra: ['--repl-diskless-sync-delay', '0'],
  });
  const replica = await startRedis(fx, {
    name: `${variant}-replica`,
    dir: fx.dir(`${variant}-replica`),
    extra: ['--replicaof', '127.0.0.1', String(primary.port)],
  });
  await until(
    () => info(replica.client, 'replication'),
    (r) => r.master_link_status === 'up' && r.master_sync_in_progress === '0',
    `${variant}: replica never synchronized`
  );
  if (inject) fail('injected', `intentional fixture failure (${variant})`);
  const prefix = `drill:promotion:${variant}:${randomBytes(6).toString('hex')}`;
  const writer = openWorld(fx, primary.port, prefix);
  const run1 = await createRun(writer, `${variant}-1`);
  const run2 = await createRun(writer, `${variant}-2`);

  // Both runs on the replica, by offset and by key.
  // WAIT tracks writes on this connection. Place a barrier after the
  // World client has finished writing, then verify offsets and keys too.
  const barrier = `${prefix}:drill:replicated`;
  await primary.client.set(barrier, 'runs');
  const acked = await primary.client.call('WAIT', '1', '5000');
  const synced = await until(
    async () => [
      Number((await info(primary.client, 'replication')).master_repl_offset),
      Number((await info(replica.client, 'replication')).master_repl_offset),
    ],
    ([p, r]) => p === r,
    `${variant}: replica offset did not catch up`
  );
  expect(
    acked === 1 &&
      (await replica.client.exists(`${prefix}:{${run1}}:run`)) === 1 &&
      (await replica.client.exists(`${prefix}:{${run2}}:run`)) === 1,
    'precondition',
    `${variant}: runs are not on the replica`
  );
  const rateKey = `promo-${variant}-${randomBytes(4).toString('hex')}`;
  const tatKey = `${prefix}:rate:${rateKey}`;
  let first;
  let offsets;
  if (variant === 'stale') {
    // Cut the replica off: it follows an owned listener that drops every
    // connection, and keeps its data.
    const dead = await blackhole(fx);
    await assertOwned(replica);
    await replica.client.call('REPLICAOF', '127.0.0.1', String(dead));
    await until(
      async () => [
        await info(replica.client, 'replication'),
        await info(primary.client, 'replication'),
      ],
      ([r, p]) =>
        r.master_link_status === 'down' &&
        Number(r.master_port) === dead &&
        p.connected_slaves === '0',
      'stale: replication was not interrupted'
    );
    const replicaOffset = Number(
      (await info(replica.client, 'replication')).master_repl_offset
    );
    first = await rateCall(writer, run1, rateKey);
    const primaryOffset = Number(
      (await info(primary.client, 'replication')).master_repl_offset
    );
    offsets = { synced: synced[0], replicaOffset, primaryOffset };
    expect(
      first.type === 'rate_acquired' &&
        primaryOffset > replicaOffset &&
        (await primary.client.get(tatKey)) !== null &&
        (await replica.client.get(tatKey)) === null &&
        (await replica.client.hlen(`${prefix}:{${run1}}:ev`)) <
          (await primary.client.hlen(`${prefix}:{${run1}}:ev`)),
      'precondition',
      `stale: the replica is not behind (${JSON.stringify(offsets)})`
    );
  } else {
    first = await rateCall(writer, run1, rateKey);
    await primary.client.set(barrier, 'rate');
    const waited = await primary.client.call('WAIT', '1', '5000');
    const caught = await until(
      async () => [
        Number((await info(primary.client, 'replication')).master_repl_offset),
        Number((await info(replica.client, 'replication')).master_repl_offset),
      ],
      ([p, r]) => p === r,
      'control: replica did not catch up'
    );
    offsets = {
      synced: synced[0],
      replicaOffset: caught[1],
      primaryOffset: caught[0],
    };
    expect(
      first.type === 'rate_acquired' &&
        waited === 1 &&
        (await replica.client.get(tatKey)) ===
          (await primary.client.get(tatKey)),
      'precondition',
      'control: the replica does not hold the reservation'
    );
  }
  const primaryLog = await logOf(writer, run1);
  await closeWorld(fx, writer);

  // Fail over: the primary dies, the replica is promoted as it is.
  const killedAt = Date.now();
  await killRedis(primary);
  await assertOwned(replica);
  await replica.client.call('REPLICAOF', 'NO', 'ONE');
  await until(
    () => info(replica.client, 'replication'),
    (r) => r.role === 'master',
    `${variant}: replica was not promoted`
  );
  const promotedAt = Date.now();
  const world = openWorld(fx, replica.port, prefix);
  const second = await rateCall(world, run2, rateKey);
  const gapMs = second.ackAt - first.ackAt;
  const result = {
    version: replica.version,
    offsets,
    firstAdmission: first.type,
    secondCall: second.type,
    secondAfterFirstMs: gapMs,
    killToPromotedMs: promotedAt - killedAt,
  };
  if (variant === 'stale') {
    expect(
      second.type === 'rate_acquired' && gapMs < RATE_PERIOD_MS,
      'ledger',
      `stale: expected a second admission inside the minute, got ${second.type}`
    );
    // A worker that saw the lost write now carries a fence count the
    // promoted history no longer has.
    const promotedLog = await logOf(world, run1);
    const fenced = await world.events
      .create(
        run1,
        {
          eventType: 'wait_created',
          specVersion: sdk.SPEC_VERSION_RATE_LIMITS,
          correlationId: `wait_${randomBytes(6).toString('hex')}`,
          eventData: { resumeAt: new Date(Date.now() + 60_000) },
        },
        { inBand: true, expectedSeqInBand: primaryLog.snapshot?.seqInBand }
      )
      .then(
        () => 'accepted',
        (error) => error?.name ?? 'Error'
      );
    expect(
      fenced === 'InBandSupersededError',
      'ledger',
      `unexpected stale fence result: ${fenced}`
    );
    result.lostEvents =
      primaryLog.eventIds.length - promotedLog.eventIds.length;
    expect(
      result.lostEvents === 1,
      'ledger',
      'stale replica must lose exactly the last event'
    );
    result.staleWorkerWrite = fenced;
    result.duplicateAdmission = true;
  } else {
    expect(
      second.type === 'rate_created' &&
        second.acquireAt >= first.acquireAt + RATE_PERIOD_MS - 1,
      'ledger',
      `control: expected the second call to wait, got ${second.type}`
    );
    expect(
      sameLog(await logOf(world, run1), primaryLog),
      'ledger',
      'control lost events'
    );
    result.lostEvents = 0;
    result.duplicateAdmission = false;
  }
  return result;
}

// ---------------------------------------------------------------------------
// Scenario: teardown after an intentional failure

async function teardown() {
  const fx = new Fixture('teardown-probe');
  let pids = [];
  let port;
  const root = fx.root;
  try {
    const server = await startRedis(fx, {
      name: 'probe',
      dir: fx.dir('probe'),
    });
    port = server.port;
    const holder = spawnHolder(fx, server, 'drill:teardown');
    await holder.waitFor((l) => l.holder === 'ready', 'never became ready');
    pids = fx.children.map((c) => c.pid);
    fail('injected', 'intentional fixture failure (teardown probe)');
  } catch (error) {
    expect(
      error.category === 'injected',
      'process',
      'unexpected teardown failure'
    );
  } finally {
    const cleaned = await fx.cleanup();
    report('teardown.cleaned', cleaned);
    expect(!cleaned.processFailed, 'process', 'teardown child failed');
  }
  const alive = pids.filter(isAlive);
  expect(
    pids.length === 2 &&
      alive.length === 0 &&
      !(await accepts(port)) &&
      !fs.existsSync(root),
    'process',
    `teardown left something behind: ${JSON.stringify({ alive, port })}`
  );
  return { processesStopped: pids.length, portClosed: true, dirRemoved: true };
}

// ---------------------------------------------------------------------------

async function runScenario(name) {
  const startedAt = Date.now();
  if (name === 'teardown') {
    const result = await withTimeout(teardown(), name);
    return { scenario: name, ok: true, ms: Date.now() - startedAt, result };
  }
  const fx = new Fixture(name);
  const inject = args['inject-failure'] === name;
  let outcome;
  try {
    const run = { restart, restore, promotion }[name];
    const result = await withTimeout(
      Promise.race([run(fx, inject), fx.processFailure.promise]),
      name
    );
    outcome = { scenario: name, ok: true, result };
  } catch (error) {
    outcome = {
      scenario: name,
      ok: false,
      category: error.category ?? 'error',
      error: error.drillMessage,
    };
  }
  outcome.cleanup = await fx.cleanup();
  outcome.ms = Date.now() - startedAt;
  if (outcome.cleanup.processFailed) {
    outcome.ok = false;
    outcome.category = 'process';
  }
  if (
    outcome.cleanup.survivors.length > 0 ||
    outcome.cleanup.portsStillOpen.length > 0 ||
    !outcome.cleanup.directoryRemoved
  ) {
    outcome.ok = false;
    outcome.category = 'cleanup';
  }
  return outcome;
}

function withTimeout(promise, name) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => {
        const error = new Error(`${name} exceeded ${SCENARIO_TIMEOUT_MS} ms`);
        error.category = 'timeout';
        reject(error);
      }, SCENARIO_TIMEOUT_MS);
    }),
  ]).finally(() => clearTimeout(timer));
}

async function cleanupAll() {
  for (const fx of [...fixtures]) await fx.cleanup().catch(() => {});
}

async function main() {
  const selected =
    args.scenario === 'all' ? SCENARIOS : args.scenario.split(',');
  for (const name of selected) {
    if (!SCENARIOS.includes(name)) {
      console.error(`Unknown scenario ${name}`);
      process.exit(2);
    }
  }
  if (
    args['inject-failure'] !== undefined &&
    (!selected.includes(args['inject-failure']) ||
      args['inject-failure'] === 'teardown')
  ) {
    console.error('Select restart, restore or promotion to inject a failure');
    process.exit(2);
  }
  if (!fs.existsSync(DIST)) {
    console.error(`${DIST} is missing: run pnpm build first`);
    process.exit(2);
  }
  for (const signal of ['SIGINT', 'SIGTERM']) {
    process.on(signal, () => {
      cleanupAll().finally(() => process.exit(130));
    });
  }
  ({ Redis } = await import('ioredis'));
  World = await import(pathToFileURL(DIST).href);
  sdk = await import('@workflow/world');
  report('drill.start', {
    scenarios: selected,
    node: process.version,
    redisServer: onPath('redis-server') ?? 'missing',
    package: DIST,
    // The commit and a digest of dist/: which build this report covers.
    ...packageEvidence(),
    scrubbedEnvironment: scrubbed,
  });
  const outcomes = [];
  for (const name of selected) {
    const outcome = await runScenario(name);
    report(`scenario.${outcome.ok ? 'passed' : 'failed'}`, outcome);
    outcomes.push(outcome);
    if (!outcome.ok) break;
  }
  await cleanupAll();
  const survivors = [...allChildren].filter(isAlive);
  const ok = outcomes.every((o) => o.ok) && survivors.length === 0;
  report('drill.done', {
    ok,
    passed: outcomes.filter((o) => o.ok).map((o) => o.scenario),
    failed: outcomes.filter((o) => !o.ok).map((o) => o.scenario),
    childProcesses: allChildren.size,
    survivors,
  });
  process.exit(ok ? 0 : 1);
}

// Dispatch last, once every module-level binding exists.
if (args.url !== undefined || args.prefix !== undefined) {
  console.error(
    'The drill starts its own Redis and accepts no endpoint or prefix'
  );
  process.exit(2);
}
if (args['internal-holder']) await runHolder();
else {
  try {
    await main();
  } catch (error) {
    await cleanupAll();
    report('drill.failed', {
      category: error.category ?? 'error',
      name: error.name,
    });
    process.exit(1);
  }
}
