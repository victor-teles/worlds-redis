#!/usr/bin/env node
/**
 * Runs the upstream Workflow SDK end-to-end suite against this World.
 *
 *   pnpm e2e -- --app nextjs-turbopack --vm node --lane prod
 *
 * Mirrors upstream's `e2e-local-postgres` job (`.github/workflows/tests.yml`
 * at the pinned SHA), with this package in place of the Postgres World:
 *
 * 1. `.e2e/upstream` is cloned at the pinned SHA, installed with upstream's
 *    pnpm and built once per SHA (a stamp file in `.e2e/` records it).
 * 2. This package is built, packed and installed from the tarball into a
 *    temporary directory outside the repository. `WORKFLOW_TARGET_WORLD` is
 *    that directory's absolute path, the pattern upstream uses for an
 *    out-of-tree World.
 * 3. A clean Redis: a disposable `redis:7-alpine` container (or a local
 *    `redis-server` when Docker is missing), or `--redis-url` with a key
 *    prefix of its own that is flushed before and after.
 * 4. The workbench app is built with `local-build.test.ts`, started, and the
 *    runner runs the lane. The app server and Redis are always stopped.
 *
 * Every log goes to `.e2e/logs/<run>/`; the last lines printed say where.
 * `--evidence <file>` also writes what was tested: the commit, the package
 * version as packed and as installed, the tarball's sha256, the upstream
 * commit and the test counts. A lane that runs no test fails.
 */
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const UPSTREAM_REPO = 'https://github.com/vercel/workflow.git';
const UPSTREAM_SHA = '5382eb33794c83aafd5fb1131aa88558b7167cf1';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const E2E_DIR = path.join(ROOT, '.e2e');
const UP = path.join(E2E_DIR, 'upstream');
const STAMP = path.join(E2E_DIR, 'upstream-stamp.json');

const APPS = [
  'nextjs-turbopack',
  'nextjs-webpack',
  'nitro',
  'sveltekit',
  'nuxt',
  'hono',
  'vite',
  'express',
  'fastify',
  'nest',
  'astro',
  'tanstack-start',
];
const LANES = ['prod', 'spec9', 'spec8', 'dev'];
const VMS = ['node', 'quickjs'];
/** Upstream's `test:e2e` file list (`UP/package.json`). */
const E2E_FILES = [
  'packages/core/e2e/e2e.test.ts',
  'packages/core/e2e/e2e-agent.test.ts',
  'packages/core/e2e/e2e-dynamic-workflow.test.ts',
];

const USAGE = `Usage: pnpm e2e -- --app <app> [options]

  --app <name>          workbench app (${APPS.join(', ')})
  --vm <node|quickjs>   workflow VM (default: node)
  --lane <lane>         prod | spec9 | spec8 | dev (default: prod)
  --redis-url <url>     reuse this Redis (default: WORKFLOW_REDIS_URL, else
                        a disposable container); a dedicated key prefix is
                        flushed before and after the run
  -t, --test <pattern>  only tests whose name matches (vitest -t)
  --files <a,b>         runner test files instead of upstream's test:e2e list
  --no-expect           do not set WORKFLOW_E2E_EXPECT_START_HOOK /
                        WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS on the runner
  --queue-auth-split    run the suite with WORKFLOW_QUEUE_AUTH=off and dynamic
                        workflows off, then e2e-dynamic-workflow.test.ts alone
                        with auth on (upstream's local-lane split)
  --resolve-symlinks    resolve the workbench's symlinks first, as upstream CI
                        does for non-Next.js apps (default: on when CI=true);
                        the workbench is restored from git afterwards
  --rebuild-upstream    reinstall and rebuild .e2e/upstream even if stamped
  --skip-app-build      reuse the app's previous build (prod lanes)
  --keep                keep the temporary World install and staged app
  --prepare             only clone, install and build .e2e/upstream, then exit
  --upstream-prebuilt   install .e2e/upstream but do not build it: its package
                        builds come from elsewhere (CI restores an artifact)
  --evidence <file>     write the tested commit, package version, tarball
                        sha256, upstream commit and test counts as JSON
  --expect-commit <sha> fail unless HEAD is this commit and the tree is clean
  --package-version <v>
                        pack the package as version v (the release tag's);
                        package.json is restored after packing
  -h, --help            this text`;

// ---------------------------------------------------------------------------
// Arguments
// ---------------------------------------------------------------------------

function parseCli() {
  const argv = process.argv.slice(2).filter((arg) => arg !== '--');
  const { values } = parseArgs({
    args: argv,
    options: {
      app: { type: 'string' },
      vm: { type: 'string', default: 'node' },
      lane: { type: 'string', default: 'prod' },
      'redis-url': { type: 'string' },
      test: { type: 'string', short: 't' },
      files: { type: 'string' },
      'no-expect': { type: 'boolean', default: false },
      'queue-auth-split': { type: 'boolean', default: false },
      'resolve-symlinks': {
        type: 'boolean',
        default: process.env.CI === 'true',
      },
      'rebuild-upstream': { type: 'boolean', default: false },
      'skip-app-build': { type: 'boolean', default: false },
      keep: { type: 'boolean', default: false },
      prepare: { type: 'boolean', default: false },
      'upstream-prebuilt': { type: 'boolean', default: false },
      evidence: { type: 'string' },
      'expect-commit': { type: 'string' },
      'package-version': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  if (values.help) {
    console.log(USAGE);
    process.exit(0);
  }
  const fail = (message) => {
    console.error(`${message}\n\n${USAGE}`);
    process.exit(2);
  };
  if (!values.prepare && !APPS.includes(values.app)) {
    fail(`--app must be one of: ${APPS.join(', ')}`);
  }
  if (!VMS.includes(values.vm)) fail(`--vm must be one of: ${VMS.join(', ')}`);
  if (!LANES.includes(values.lane)) {
    fail(`--lane must be one of: ${LANES.join(', ')}`);
  }
  if (values['queue-auth-split'] && values.lane === 'dev') {
    fail('--queue-auth-split applies to the prod, spec9 and spec8 lanes');
  }
  return {
    app: values.app,
    vm: values.vm,
    lane: values.lane,
    redisUrl: values['redis-url'] ?? process.env.WORKFLOW_REDIS_URL,
    testPattern: values.test,
    files: values.files?.split(',').filter(Boolean),
    expect: !values['no-expect'],
    queueAuthSplit: values['queue-auth-split'],
    resolveSymlinks: values['resolve-symlinks'],
    rebuildUpstream: values['rebuild-upstream'],
    skipAppBuild: values['skip-app-build'],
    keep: values.keep,
    prepare: values.prepare,
    upstreamPrebuilt: values['upstream-prebuilt'],
    evidence: values.evidence && path.resolve(values.evidence),
    expectCommit: values['expect-commit'],
    packageVersion: values['package-version'],
  };
}

// ---------------------------------------------------------------------------
// Process helpers
// ---------------------------------------------------------------------------

const cleanups = [];
let cleanupRun = null;
/** The exit code of the first signal received, if any. */
let signalExitCode = null;
/** Foreground commands (`run`), stopped on a signal. */
const activeChildren = new Set();

/** Registers `fn` to run on exit, newest first. */
function onCleanup(fn) {
  cleanups.push(fn);
}

/** Runs the cleanups once; every caller waits for the same run. */
function runCleanups() {
  cleanupRun ??= (async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop();
      try {
        await fn();
      } catch (error) {
        console.error(`[e2e] cleanup step failed: ${error?.message ?? error}`);
      }
    }
  })();
  return cleanupRun;
}

for (const [signal, code] of [
  ['SIGINT', 130],
  ['SIGTERM', 143],
  ['SIGHUP', 129],
]) {
  process.on(signal, () => {
    console.error(`\n[e2e] ${signal}: stopping`);
    signalExitCode ??= code;
    for (const child of activeChildren) child.kill('SIGTERM');
    runCleanups().finally(() => process.exit(signalExitCode));
  });
}

function log(message) {
  console.log(`[e2e] ${message}`);
}

/**
 * Runs a command to completion. Output goes to `logFile` (appended) and,
 * unless `quiet`, to this process's stdout/stderr as well. Rejects on a
 * non-zero exit unless `allowFailure`; resolves with the exit code.
 */
function run(command, args, { cwd, env, logFile, quiet = false } = {}) {
  return new Promise((resolve, reject) => {
    if (signalExitCode !== null) {
      reject(new Error('interrupted'));
      return;
    }
    const out = logFile ? fs.createWriteStream(logFile, { flags: 'a' }) : null;
    out?.write(`\n$ ${command} ${args.join(' ')}  (cwd: ${cwd ?? ROOT})\n`);
    const child = spawn(command, args, {
      cwd: cwd ?? ROOT,
      env: env ?? process.env,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    activeChildren.add(child);
    child.once('exit', () => activeChildren.delete(child));
    const forward = (stream) => (chunk) => {
      out?.write(chunk);
      if (!quiet) stream.write(chunk);
    };
    child.stdout.on('data', forward(process.stdout));
    child.stderr.on('data', forward(process.stderr));
    child.once('error', (error) => {
      out?.end();
      reject(error);
    });
    child.once('close', (code, signal) => {
      out?.end(() => resolve(signal ? 1 : (code ?? 1)));
    });
  });
}

async function mustRun(command, args, options = {}) {
  const code = await run(command, args, options);
  if (code !== 0) {
    const where = options.logFile ? ` (log: ${options.logFile})` : '';
    if (options.logFile && options.quiet) printTail(options.logFile, 40);
    throw new Error(
      `\`${command} ${args.join(' ')}\` exited with ${code}${where}`
    );
  }
}

function capture(command, args, options = {}) {
  return execFileSync(command, args, {
    cwd: ROOT,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    ...options,
  }).trim();
}

function commandExists(command) {
  try {
    execFileSync(command, ['--version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
}

function printTail(file, lines) {
  try {
    const text = fs.readFileSync(file, 'utf8').split('\n');
    console.error(
      `[e2e] last ${lines} lines of ${file}:\n${text.slice(-lines).join('\n')}`
    );
  } catch {}
}

/**
 * A stopped dev server's watchers can still be flushing files for a moment,
 * so retry instead of failing on ENOTEMPTY.
 */
function removeDir(dir) {
  fs.rmSync(dir, {
    recursive: true,
    force: true,
    maxRetries: 10,
    retryDelay: 500,
  });
}

async function freePort() {
  return await new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

async function portInUse(port) {
  return await new Promise((resolve) => {
    const socket = net.connect({ port, host: '127.0.0.1' });
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('error', () => resolve(false));
  });
}

// ---------------------------------------------------------------------------
// Node.js matching upstream's .node-version
// ---------------------------------------------------------------------------

function parseVersion(text) {
  const match = /^v?(\d+)\.(\d+)\.(\d+)/.exec(text.trim());
  if (!match) throw new Error(`Cannot parse Node.js version ${text}`);
  return match.slice(1).map(Number);
}

function compareVersions(a, b) {
  for (let i = 0; i < 3; i++) if (a[i] !== b[i]) return a[i] - b[i];
  return 0;
}

/**
 * Upstream installs with `engineStrict`, and some of its dependencies need a
 * newer Node.js 24 than a developer may have. Use this process's Node.js when
 * it is on upstream's major and at least its `.node-version`; otherwise
 * download that exact version into `.e2e/node/` (checksum verified) and put it
 * first on PATH for every command this script runs.
 */
async function ensureNode() {
  const pinnedText = fs.readFileSync(path.join(UP, '.node-version'), 'utf8');
  const pinned = parseVersion(pinnedText);
  const current = parseVersion(process.version);
  if (current[0] === pinned[0] && compareVersions(current, pinned) >= 0) {
    return process.env.PATH;
  }
  const version = `v${pinned.join('.')}`;
  const platform = { darwin: 'darwin', linux: 'linux' }[process.platform];
  const arch = { arm64: 'arm64', x64: 'x64' }[process.arch];
  if (!platform || !arch) {
    throw new Error(
      `Node.js ${version} is required (have ${process.version}); install it`
    );
  }
  const name = `node-${version}-${platform}-${arch}`;
  const dir = path.join(E2E_DIR, 'node', name);
  const bin = path.join(dir, 'bin');
  if (!fs.existsSync(path.join(bin, 'node'))) {
    log(`Node.js ${process.version} is older than upstream's ${version}`);
    log(`downloading ${name} into ${path.dirname(dir)}`);
    const base = `https://nodejs.org/dist/${version}`;
    const sums = await (await fetch(`${base}/SHASUMS256.txt`)).text();
    const expected = sums
      .split('\n')
      .find((line) => line.endsWith(`  ${name}.tar.gz`))
      ?.split(/\s+/)[0];
    if (!expected) throw new Error(`No checksum for ${name}.tar.gz`);
    const response = await fetch(`${base}/${name}.tar.gz`);
    if (!response.ok) {
      throw new Error(`Downloading ${name}: HTTP ${response.status}`);
    }
    const bytes = Buffer.from(await response.arrayBuffer());
    const actual = createHash('sha256').update(bytes).digest('hex');
    if (actual !== expected) {
      throw new Error(`Checksum mismatch for ${name}.tar.gz`);
    }
    fs.mkdirSync(path.dirname(dir), { recursive: true });
    const archive = path.join(path.dirname(dir), `${name}.tar.gz`);
    fs.writeFileSync(archive, bytes);
    execFileSync('tar', ['-xzf', archive, '-C', path.dirname(dir)]);
    fs.rmSync(archive);
  }
  log(`using Node.js ${version} from ${bin}`);
  return `${bin}${path.delimiter}${process.env.PATH}`;
}

// ---------------------------------------------------------------------------
// Upstream checkout
// ---------------------------------------------------------------------------

function readStamp() {
  try {
    return JSON.parse(fs.readFileSync(STAMP, 'utf8'));
  } catch {
    return {};
  }
}

function writeStamp(stamp) {
  fs.writeFileSync(STAMP, `${JSON.stringify(stamp, null, 2)}\n`);
}

async function ensureUpstreamCheckout(logFile) {
  let cloned = false;
  if (!fs.existsSync(path.join(UP, '.git'))) {
    log(`cloning ${UPSTREAM_REPO} into ${UP}`);
    fs.mkdirSync(E2E_DIR, { recursive: true });
    await mustRun(
      'git',
      ['clone', '--filter=blob:none', '--no-checkout', UPSTREAM_REPO, UP],
      { logFile, quiet: true }
    );
    cloned = true;
  }
  const head = capture('git', ['-C', UP, 'rev-parse', 'HEAD']);
  if (head === UPSTREAM_SHA && !cloned) return;
  const dirty = cloned
    ? ''
    : capture('git', [
        '-C',
        UP,
        'status',
        '--porcelain',
        '--untracked-files=no',
      ]);
  if (dirty) {
    throw new Error(
      `${UP} has modified tracked files; restore them before moving it to ${UPSTREAM_SHA}:\n${dirty}`
    );
  }
  log(`checking out upstream ${UPSTREAM_SHA}`);
  await mustRun('git', ['-C', UP, 'fetch', 'origin', UPSTREAM_SHA], {
    logFile,
    quiet: true,
  });
  await mustRun('git', ['-C', UP, 'checkout', '--detach', UPSTREAM_SHA], {
    logFile,
    quiet: true,
  });
}

async function ensureUpstreamBuilt(env, logFile, { force, prebuilt }) {
  const stamp = readStamp();
  const fresh = stamp.sha === UPSTREAM_SHA && !force;
  if (fresh && stamp.installed && stamp.built) {
    log(`upstream already installed and built at ${UPSTREAM_SHA.slice(0, 12)}`);
    return;
  }
  if (!fresh || !stamp.installed) {
    log(`installing upstream dependencies (log: ${logFile})`);
    writeStamp({ sha: UPSTREAM_SHA });
    await mustRun('pnpm', ['install', '--frozen-lockfile'], {
      cwd: UP,
      env,
      logFile,
      quiet: true,
    });
    writeStamp({ sha: UPSTREAM_SHA, installed: true });
  }
  if (prebuilt) {
    log('upstream packages are prebuilt (--upstream-prebuilt): not building');
    writeStamp({ sha: UPSTREAM_SHA, installed: true, built: true });
    return;
  }
  log(`building upstream packages (log: ${logFile})`);
  await mustRun(
    'pnpm',
    ['turbo', 'run', 'build', '--filter=!./workbench/*', '--ui=stream'],
    { cwd: UP, env, logFile, quiet: true }
  );
  writeStamp({
    sha: UPSTREAM_SHA,
    installed: true,
    built: true,
    builtAt: new Date().toISOString(),
  });
}

// ---------------------------------------------------------------------------
// This World, packed and installed out of tree
// ---------------------------------------------------------------------------

async function installWorld(env, tmpDir, logFile, setVersion) {
  const manifestPath = path.join(ROOT, 'package.json');
  const manifestText = fs.readFileSync(manifestPath, 'utf8');
  const manifest = JSON.parse(manifestText);
  const { name } = manifest;
  const version = setVersion ?? manifest.version;
  log(`building and packing ${name}@${version} (log: ${logFile})`);
  await mustRun('pnpm', ['build'], { env, logFile, quiet: true });
  const packDir = path.join(tmpDir, 'pack');
  fs.mkdirSync(packDir, { recursive: true });
  // The release stamps the tag's version at publish time, so pack the same
  // way; the committed package.json comes back as it was.
  if (version !== manifest.version) {
    fs.writeFileSync(
      manifestPath,
      `${JSON.stringify({ ...manifest, version }, null, 2)}\n`
    );
  }
  try {
    await mustRun('pnpm', ['pack', '--pack-destination', packDir], {
      env,
      logFile,
      quiet: true,
    });
  } finally {
    fs.writeFileSync(manifestPath, manifestText);
  }
  const tarball = fs.readdirSync(packDir).find((f) => f.endsWith('.tgz'));
  if (!tarball) throw new Error(`pnpm pack wrote no tarball into ${packDir}`);
  const prefix = path.join(tmpDir, 'world');
  fs.mkdirSync(prefix, { recursive: true });
  await mustRun(
    'npm',
    [
      'install',
      '--prefix',
      prefix,
      '--no-save',
      '--no-audit',
      '--no-fund',
      '--no-package-lock',
      path.join(packDir, tarball),
    ],
    { env, logFile, quiet: true }
  );
  const worldDir = path.join(prefix, 'node_modules', name);
  if (!fs.existsSync(path.join(worldDir, 'package.json'))) {
    throw new Error(`${name} was not installed into ${worldDir}`);
  }
  const installed = JSON.parse(
    fs.readFileSync(path.join(worldDir, 'package.json'), 'utf8')
  );
  if (installed.version !== version) {
    throw new Error(
      `installed ${name} is ${installed.version}, packed ${version}`
    );
  }
  const bytes = fs.readFileSync(path.join(packDir, tarball));
  const sha256 = createHash('sha256').update(bytes).digest('hex');
  log(`WORKFLOW_TARGET_WORLD=${worldDir}`);
  log(`tested tarball ${tarball} sha256 ${sha256}`);
  return {
    worldDir,
    packageName: name,
    packageVersion: version,
    installedVersion: installed.version,
    tarball: { name: tarball, bytes: bytes.length, sha256 },
  };
}

/** HEAD of this checkout, and whether tracked or new files changed. */
function checkoutState() {
  return {
    commit: capture('git', ['rev-parse', 'HEAD']),
    dirty: capture('git', ['status', '--porcelain']) !== '',
  };
}

// ---------------------------------------------------------------------------
// Redis
// ---------------------------------------------------------------------------

async function waitForRedis(url, timeoutMs = 30_000) {
  const Redis = loadIoredis();
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const client = new Redis(url, {
      lazyConnect: true,
      maxRetriesPerRequest: 0,
      enableOfflineQueue: false,
      retryStrategy: () => null,
    });
    client.on('error', () => {});
    try {
      await client.connect();
      if ((await client.ping()) === 'PONG') return;
    } catch {
    } finally {
      client.disconnect();
    }
    if (Date.now() > deadline) {
      throw new Error(`Redis at ${url} did not answer PING`);
    }
    await sleep(250);
  }
}

function loadIoredis() {
  const mod = createRequire(path.join(ROOT, 'package.json'))('ioredis');
  return mod.Redis ?? mod.default ?? mod;
}

/** Deletes every key under `prefix:` (SCAN + UNLINK; no FLUSHDB). */
async function flushPrefix(url, prefix) {
  const Redis = loadIoredis();
  const client = new Redis(url, { maxRetriesPerRequest: 1 });
  try {
    let cursor = '0';
    let removed = 0;
    do {
      const [next, keys] = await client.scan(
        cursor,
        'MATCH',
        `${prefix}:*`,
        'COUNT',
        1000
      );
      cursor = next;
      if (keys.length > 0) removed += await client.unlink(...keys);
    } while (cursor !== '0');
    return removed;
  } finally {
    client.disconnect();
  }
}

/**
 * Returns `{ url, keyPrefix? }`. A reused Redis gets a key prefix of this
 * run's own, flushed now and on exit; a started one is removed on exit.
 */
async function startRedis(options, runId, logDir) {
  if (options.redisUrl) {
    const url = options.redisUrl;
    const keyPrefix = `e2e-${runId}`;
    await waitForRedis(url);
    await flushPrefix(url, keyPrefix);
    onCleanup(async () => {
      const removed = await flushPrefix(url, keyPrefix);
      log(`flushed ${removed} keys under ${keyPrefix}: in ${url}`);
    });
    log(`reusing Redis ${url} with key prefix ${keyPrefix}`);
    return { url, keyPrefix };
  }

  if (commandExists('docker')) {
    const name = `better-world-redis-e2e-${runId}`;
    capture('docker', [
      'run',
      '--detach',
      '--rm',
      '--name',
      name,
      '--publish',
      '127.0.0.1::6379',
      'redis:7-alpine',
      'redis-server',
      '--save',
      '',
      '--appendonly',
      'no',
    ]);
    onCleanup(async () => {
      try {
        fs.writeFileSync(
          path.join(logDir, 'redis.log'),
          capture('docker', ['logs', name])
        );
      } catch {}
      capture('docker', ['rm', '--force', name]);
      log(`removed Redis container ${name}`);
    });
    const mapping = capture('docker', ['port', name, '6379/tcp'])
      .split('\n')[0]
      .trim();
    const port = Number(mapping.slice(mapping.lastIndexOf(':') + 1));
    const url = `redis://127.0.0.1:${port}`;
    await waitForRedis(url);
    log(`started Redis container ${name} at ${url}`);
    return { url };
  }

  if (commandExists('redis-server')) {
    const port = await freePort();
    const child = spawn(
      'redis-server',
      ['--port', String(port), '--bind', '127.0.0.1', '--save', ''],
      {
        stdio: ['ignore', fs.openSync(path.join(logDir, 'redis.log'), 'a'), 2],
      }
    );
    onCleanup(async () => {
      child.kill('SIGTERM');
      log(`stopped redis-server on port ${port}`);
    });
    const url = `redis://127.0.0.1:${port}`;
    await waitForRedis(url);
    log(`started redis-server at ${url}`);
    return { url };
  }

  throw new Error(
    'Need Docker or redis-server to start a Redis, or pass --redis-url'
  );
}

// ---------------------------------------------------------------------------
// Workbench app
// ---------------------------------------------------------------------------

/** The app's port, as upstream's local lanes set `DEPLOYMENT_URL`. */
function deploymentPort(app, lane) {
  if (app === 'sveltekit') return lane === 'dev' ? 5173 : 4173;
  if (app === 'astro') return 4321;
  return 3000;
}

/**
 * The dev lane's `DEV_TEST_CONFIG`: upstream passes the app's entry of its
 * test matrix (`scripts/create-test-matrix.mjs`) as JSON.
 */
function devTestConfig(app, vm) {
  const { app: entries } = JSON.parse(
    capture('node', ['scripts/create-test-matrix.mjs'], { cwd: UP })
  );
  const entry = entries.find(
    (e) => e.name === app && e.vm === vm && !e.canary && !e.snapshotThreshold
  );
  if (!entry) throw new Error(`No upstream matrix entry for ${app} (${vm})`);
  return JSON.stringify(entry);
}

/**
 * Upstream CI (`.github/actions/prepare-workbench-path`) stages the Next.js
 * workbenches outside the monorepo, installed as a user's app is; the others
 * run in place, with their symlinks resolved in CI.
 */
async function prepareWorkbench(options, env, logFile) {
  const { app } = options;
  if (app === 'nextjs-turbopack' || app === 'nextjs-webpack') {
    log(`staging workbench/${app} outside the monorepo (log: ${logFile})`);
    const before = fs.existsSync(logFile) ? fs.statSync(logFile).size : 0;
    await mustRun('node', ['scripts/stage-workbench.mjs', `workbench/${app}`], {
      cwd: UP,
      env,
      logFile,
      quiet: true,
    });
    const output = fs.readFileSync(logFile, 'utf8').slice(before);
    const staged = [...output.matchAll(/^Staged workbench: (.+)$/gm)].at(
      -1
    )?.[1];
    if (!staged) throw new Error('stage-workbench printed no staged path');
    const stageRoot = path.dirname(path.dirname(staged));
    if (!options.keep) {
      onCleanup(() => removeDir(stageRoot));
    }
    return staged.trim();
  }

  const appPath = path.join(UP, 'workbench', app);
  if (options.resolveSymlinks) {
    // resolve-symlinks.sh rewrites tracked files; put them back afterwards so
    // the upstream checkout stays pristine.
    onCleanup(async () => {
      const rel = `workbench/${app}`;
      const changed = capture('git', [
        '-C',
        UP,
        'status',
        '--porcelain',
        '--untracked-files=no',
        '--',
        rel,
      ]);
      for (const line of changed.split('\n').filter(Boolean)) {
        const file = path.join(UP, line.slice(3));
        fs.rmSync(file, { recursive: true, force: true });
      }
      capture('git', ['-C', UP, 'checkout', '--', rel]);
      log(`restored ${rel} from git`);
    });
    await mustRun('./scripts/resolve-symlinks.sh', [`workbench/${app}`], {
      cwd: UP,
      env: { ...env, CI: 'true' },
      logFile,
      quiet: true,
    });
  }
  return appPath;
}

/**
 * Starts `pnpm <script>` in the app in its own process group, so stopping it
 * also stops the framework server it forks.
 */
function startApp(appPath, script, env, logFile) {
  const out = fs.openSync(logFile, 'a');
  fs.writeSync(out, `\n$ pnpm ${script}  (cwd: ${appPath})\n`);
  const child = spawn('pnpm', [script], {
    cwd: appPath,
    env,
    detached: true,
    stdio: ['ignore', out, out],
  });
  fs.closeSync(out);
  let exited = false;
  child.once('exit', () => {
    exited = true;
  });
  const stop = async () => {
    if (exited) return;
    try {
      process.kill(-child.pid, 'SIGTERM');
    } catch {}
    for (let i = 0; i < 50 && !exited; i++) await sleep(200);
    if (!exited) {
      try {
        process.kill(-child.pid, 'SIGKILL');
      } catch {}
    }
  };
  return { child, stop, hasExited: () => exited };
}

async function waitForApp(server, deploymentUrl, logFile, timeoutMs) {
  const manifestUrl = `${deploymentUrl}/.well-known/workflow/v1/manifest.json`;
  const deadline = Date.now() + timeoutMs;
  let last = '';
  while (Date.now() < deadline) {
    if (server.hasExited()) {
      printTail(logFile, 60);
      throw new Error(`the app server exited before it was ready`);
    }
    try {
      const response = await fetch(manifestUrl, {
        signal: AbortSignal.timeout(30_000),
      });
      if (response.ok) {
        await response.arrayBuffer();
        return;
      }
      last = `HTTP ${response.status}`;
    } catch (error) {
      last = error?.cause?.code ?? error?.message ?? String(error);
    }
    await sleep(1000);
  }
  printTail(logFile, 60);
  throw new Error(
    `${manifestUrl} was not ready after ${timeoutMs / 1000}s (${last})`
  );
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

/** Summarises vitest's JSON reports; returns the number of failed tests. */
function summarise(reportFiles, summaryFile) {
  const lines = [];
  let failedTotal = 0;
  const counts = { passed: 0, failed: 0, skipped: 0, total: 0 };
  for (const file of reportFiles) {
    let report;
    try {
      report = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch {
      lines.push(`${path.basename(file)}: no report (the runner crashed?)`);
      failedTotal += 1;
      counts.failed += 1;
      continue;
    }
    const tests = report.testResults.flatMap((suite) =>
      suite.assertionResults.map((test) => ({
        ...test,
        file: path.relative(UP, suite.name),
      }))
    );
    const by = (status) => tests.filter((t) => t.status === status);
    const failed = by('failed');
    const skipped = tests.filter((t) =>
      ['skipped', 'pending', 'todo', 'disabled'].includes(t.status)
    );
    const suiteErrors = report.testResults.filter(
      (s) => s.status === 'failed' && s.assertionResults.length === 0
    );
    failedTotal += failed.length + suiteErrors.length;
    counts.passed += by('passed').length;
    counts.failed += failed.length + suiteErrors.length;
    counts.skipped += skipped.length;
    counts.total += tests.length;
    lines.push(
      `${path.basename(file)}: ${by('passed').length} passed, ${failed.length} failed, ${skipped.length} skipped (${tests.length} total)`
    );
    for (const suite of suiteErrors) {
      lines.push(
        `  SUITE FAILED ${path.relative(UP, suite.name)}: ${firstLine(suite.message)}`
      );
    }
    for (const test of failed) {
      lines.push(`  FAILED ${test.file} > ${test.fullName}`);
      lines.push(`         ${firstLine(test.failureMessages?.[0])}`);
    }
    if (skipped.length > 0) {
      lines.push('  skipped:');
      for (const test of skipped) {
        lines.push(`    - ${test.file} > ${test.fullName}`);
      }
    }
  }
  if (counts.passed === 0) {
    lines.push('No test passed: an empty lane proves nothing.');
    failedTotal += 1;
  }
  fs.writeFileSync(summaryFile, `${lines.join('\n')}\n`);
  return { failedTotal, counts, text: lines.join('\n') };
}

function firstLine(text) {
  return (
    String(text ?? '')
      .split('\n')
      .map((line) => line.trim())
      .find(Boolean) ?? '(no message)'
  ).slice(0, 400);
}

/** Moves the sidecars upstream's harness writes into its root into `logDir`. */
function collectSidecars(logDir) {
  for (const file of fs.readdirSync(UP)) {
    if (/^e2e-.*\.json$/.test(file)) {
      const target = logDir ? path.join(logDir, file) : null;
      if (target) fs.copyFileSync(path.join(UP, file), target);
      fs.rmSync(path.join(UP, file));
    }
  }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main() {
  const options = parseCli();
  const runId = `${new Date()
    .toISOString()
    .replace(/[-:]/g, '')
    .replace(/\..*/, '')}-${randomBytes(3).toString('hex')}`;
  const label = options.prepare
    ? 'prepare'
    : `${options.app}-${options.vm}-${options.lane}`;
  const logDir = path.join(E2E_DIR, 'logs', `${runId}-${label}`);
  fs.mkdirSync(logDir, { recursive: true });
  const logs = {
    setup: path.join(logDir, 'setup.log'),
    build: path.join(logDir, 'app-build.log'),
    server: path.join(logDir, 'app-server.log'),
    runner: path.join(logDir, 'runner.log'),
    summary: path.join(logDir, 'summary.txt'),
  };
  log(`run ${runId}: ${label}`);
  log(`logs: ${logDir}`);
  onCleanup(() => log(`logs: ${logDir}`));

  // Written last, on success and on failure alike; `result` stays `failed`
  // unless every test report was read and nothing failed.
  const evidence = {
    schema: 1,
    ...checkoutState(),
    upstreamSha: UPSTREAM_SHA,
    app: options.app,
    vm: options.vm,
    lane: options.lane,
    node: process.version,
    platform: `${process.platform}-${process.arch}`,
    startedAt: new Date().toISOString(),
    result: 'failed',
  };
  if (options.evidence && !options.prepare) {
    onCleanup(() => {
      evidence.finishedAt = new Date().toISOString();
      fs.mkdirSync(path.dirname(options.evidence), { recursive: true });
      fs.writeFileSync(
        options.evidence,
        `${JSON.stringify(evidence, null, 2)}\n`
      );
      log(`evidence: ${options.evidence} (${evidence.result})`);
    });
  }
  if (options.expectCommit) {
    if (evidence.commit !== options.expectCommit) {
      throw new Error(
        `HEAD is ${evidence.commit}, expected ${options.expectCommit}`
      );
    }
    if (evidence.dirty) {
      throw new Error('the checkout has changes; test a clean commit');
    }
  }

  await ensureUpstreamCheckout(logs.setup);
  const PATH = await ensureNode();
  const baseEnv = {
    ...process.env,
    PATH,
    TURBO_TELEMETRY_DISABLED: '1',
    NEXT_TELEMETRY_DISABLED: '1',
  };
  // A stale value would point the suite at another backend.
  delete baseEnv.WORKFLOW_LOCAL_DATA_DIR;
  delete baseEnv.WORKFLOW_POSTGRES_URL;
  delete baseEnv.WORKFLOW_SPEC_VERSION;
  delete baseEnv.WORKFLOW_QUEUE_AUTH;

  await ensureUpstreamBuilt(baseEnv, logs.setup, {
    force: options.rebuildUpstream,
    prebuilt: options.upstreamPrebuilt,
  });
  if (options.prepare) return 0;

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'better-world-redis-'));
  if (!options.keep) {
    onCleanup(() => removeDir(tmpDir));
  }
  const world = await installWorld(
    baseEnv,
    tmpDir,
    logs.setup,
    options.packageVersion
  );
  const { worldDir, ...packed } = world;
  Object.assign(evidence, packed);
  const redis = await startRedis(options, runId, logDir);

  const port = deploymentPort(options.app, options.lane);
  const deploymentUrl = `http://localhost:${port}`;
  const specVersion = { spec9: '9', spec8: '8' }[options.lane];

  // What upstream sets job-wide plus what the runner step sets: the app
  // server is started inside the runner step there, so it sees both.
  const worldEnv = {
    ...baseEnv,
    WORKFLOW_PUBLIC_MANIFEST: '1',
    WORKFLOW_TARGET_WORLD: worldDir,
    WORKFLOW_REDIS_URL: redis.url,
    ...(redis.keyPrefix ? { WORKFLOW_REDIS_KEY_PREFIX: redis.keyPrefix } : {}),
    ...(specVersion ? { WORKFLOW_SPEC_VERSION: specVersion } : {}),
  };

  const appPath = await prepareWorkbench(options, worldEnv, logs.setup);
  log(`workbench: ${appPath}`);
  const laneEnv = {
    ...worldEnv,
    APP_NAME: options.app,
    WORKBENCH_APP_PATH: appPath,
    DEPLOYMENT_URL: deploymentUrl,
    WORKFLOW_VM: options.vm,
    NODE_OPTIONS: [process.env.NODE_OPTIONS, '--enable-source-maps']
      .filter(Boolean)
      .join(' '),
    ...(options.lane === 'dev'
      ? {
          DEV_TEST_CONFIG: devTestConfig(options.app, options.vm),
          WORKFLOW_DEV_HMR_LOGS: '1',
        }
      : {}),
  };

  if (options.lane !== 'dev' && !options.skipAppBuild) {
    log(`building the app with local-build.test.ts (log: ${logs.build})`);
    await mustRun(
      'pnpm',
      ['vitest', 'run', 'packages/core/e2e/local-build.test.ts'],
      {
        cwd: UP,
        env: {
          ...worldEnv,
          APP_NAME: options.app,
          WORKBENCH_APP_PATH: appPath,
          // As in upstream CI: local-build.test.ts then keeps the source-map
          // fixture package it adds to nextjs-turbopack, which the built
          // pages router bundle still loads at runtime. Without it the
          // "pages router" tests get a 500 from /api/trigger-pages.
          CI: 'true',
        },
        logFile: logs.build,
        quiet: true,
      }
    );
  }

  if (await portInUse(port)) {
    throw new Error(
      `port ${port} is already in use; stop whatever listens there first`
    );
  }

  let server = null;
  const startServer = async (env, note) => {
    if (server) await server.stop();
    const script = options.lane === 'dev' ? 'dev' : 'start';
    log(`starting the app: pnpm ${script}${note} (log: ${logs.server})`);
    server = startApp(appPath, script, env, logs.server);
    await waitForApp(
      server,
      deploymentUrl,
      logs.server,
      options.lane === 'dev' ? 300_000 : 120_000
    );
    log(`app ready at ${deploymentUrl}`);
  };
  onCleanup(async () => {
    if (server) {
      await server.stop();
      log('stopped the app server');
    }
  });

  const dynamicEnv = { WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS: '1' };
  const expectEnv = options.expect
    ? {
        WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS: '1',
        WORKFLOW_E2E_EXPECT_START_HOOK: '1',
      }
    : {};
  const filterArgs = options.testPattern ? ['-t', options.testPattern] : [];
  const reports = [];
  collectSidecars(null);

  const runVitest = async (name, files, env) => {
    const report = path.join(logDir, `${name}.json`);
    reports.push(report);
    log(`runner: ${name} (log: ${logs.runner})`);
    return await run(
      'pnpm',
      [
        'vitest',
        'run',
        ...files,
        ...filterArgs,
        '--reporter=verbose',
        '--reporter=json',
        `--outputFile=${report}`,
      ],
      { cwd: UP, env, logFile: logs.runner }
    );
  };

  const files = options.files ?? E2E_FILES;
  if (options.lane === 'dev') {
    const env = { ...laneEnv, ...dynamicEnv };
    await startServer(env, '');
    await runVitest('dev', ['packages/core/e2e/dev.test.ts'], env);
    await runVitest('e2e', files, { ...env, ...expectEnv });
  } else if (options.queueAuthSplit) {
    const offEnv = { ...laneEnv, WORKFLOW_QUEUE_AUTH: 'off' };
    await startServer(offEnv, ' with WORKFLOW_QUEUE_AUTH=off');
    const { WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS: _, ...offExpect } =
      expectEnv;
    await runVitest(
      'e2e-queue-auth-off',
      files.filter((f) => !f.includes('e2e-dynamic-workflow')),
      { ...offEnv, ...offExpect }
    );
    const onEnv = { ...laneEnv, ...dynamicEnv };
    await startServer(onEnv, ' with dynamic workflows and queue auth on');
    await runVitest(
      'e2e-dynamic',
      ['packages/core/e2e/e2e-dynamic-workflow.test.ts'],
      { ...onEnv, ...expectEnv }
    );
  } else {
    const env = { ...laneEnv, ...dynamicEnv };
    await startServer(env, '');
    await runVitest('e2e', files, { ...env, ...expectEnv });
  }

  collectSidecars(logDir);
  const { failedTotal, counts, text } = summarise(reports, logs.summary);
  evidence.tests = counts;
  evidence.result = failedTotal === 0 ? 'passed' : 'failed';
  console.log(`\n[e2e] ${label} summary\n${text}\n`);
  log(`summary: ${logs.summary}`);
  log(`runner log: ${logs.runner}`);
  log(`app server log: ${logs.server}`);
  return failedTotal === 0 ? 0 : 1;
}

let exitCode = 1;
try {
  exitCode = await main();
} catch (error) {
  console.error(`[e2e] ${error?.stack ?? error}`);
  exitCode = 1;
} finally {
  await runCleanups();
}
process.exit(signalExitCode ?? exitCode);
