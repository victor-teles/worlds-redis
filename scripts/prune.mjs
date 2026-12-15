#!/usr/bin/env node
/**
 * Payload pruning for this World (see README, "Data retention").
 *
 * Dry run (the default) reads run metadata only and prints counts. Apply
 * deletes the payloads of finished runs through `runs.deleteDataMany`, the
 * same bounded, resumable deletion the SDK calls. Run metadata (ids,
 * statuses, timestamps, attributes) stays.
 *
 * Needs `dist/` (run `pnpm build`). Output carries counts, the
 * continuation cursor and the key prefix; never payloads or the Redis URL.
 */
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const DIST = path.join(ROOT, 'dist');
const BATCH = 100;
const PAGE = 200;
const DEFAULT_LIMIT = 1000;
const TERMINAL = new Set(['completed', 'failed', 'cancelled']);

const HELP = `Usage: node scripts/prune.mjs --prefix <prefix> [options]

Lists, and with --apply deletes, the payloads of finished runs under one
World key prefix. Run metadata stays. Without --apply nothing is written.

Options:
  --prefix <prefix>   The World's keyPrefix. Required; there is no default.
  --url <url>         Redis URL. Default: the WORKFLOW_REDIS_URL variable.
  --before <ISO>      Only runs that finished before this time. Required
                      with --apply.
  --limit <n>         Runs examined in this invocation at most (default
                      ${DEFAULT_LIMIT}). Continue with the printed cursor.
  --cursor <runId>    Continue after this run id (from a previous output).
  --apply             Delete. Requires --prefix and --before.
  --help              This text.

Examples (a disposable prefix; replace it with yours deliberately):
  node scripts/prune.mjs --prefix prune-example --before 2026-01-01T00:00:00Z
  node scripts/prune.mjs --prefix prune-example --before 2026-01-01T00:00:00Z --apply
  node scripts/prune.mjs --prefix prune-example --before 2026-01-01T00:00:00Z --cursor <nextCursor>

Output (JSON on stdout): counts by state, the deletion summary when
applying, and nextCursor (null when the prefix was examined to the end).
Exit codes: 0 done; 1 some deletions failed (retry, or see "unresolved");
2 usage error.`;

function usage(message) {
  console.error(`prune: ${message}\n\nSee: node scripts/prune.mjs --help`);
  process.exit(2);
}

let args;
try {
  args = parseArgs({
    options: {
      prefix: { type: 'string' },
      url: { type: 'string' },
      before: { type: 'string' },
      limit: { type: 'string' },
      cursor: { type: 'string' },
      apply: { type: 'boolean', default: false },
      help: { type: 'boolean', default: false },
    },
    strict: true,
    allowPositionals: false,
  }).values;
} catch (error) {
  usage(error.message);
}

if (args.help) {
  console.log(HELP);
  process.exit(0);
}

const prefix = args.prefix;
if (prefix && /[{}\s]/u.test(prefix)) usage('invalid --prefix');
if (!prefix) usage('--prefix is required');
const url = args.url ?? process.env.WORKFLOW_REDIS_URL;
if (!url) usage('--url or WORKFLOW_REDIS_URL is required');
let before;
if (args.before !== undefined) {
  // Date.parse normalizes impossible dates and accepts ambiguous local
  // times. Never move a destructive cutoff to a different day silently.
  const iso =
    /^(\d{4}-\d{2}-\d{2})(?:T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2}))?$/;
  const day = iso.exec(args.before)?.[1];
  before = Date.parse(args.before);
  if (
    !day ||
    !Number.isFinite(before) ||
    new Date(day).toISOString().slice(0, 10) !== day
  ) {
    usage('--before must be a valid ISO date or timestamp with a time zone');
  }
}
if (args.apply && before === undefined) usage('--apply requires --before');
const limit = args.limit === undefined ? DEFAULT_LIMIT : Number(args.limit);
if (!Number.isInteger(limit) || limit < 1) {
  usage('--limit must be a positive integer');
}

const load = (file) => import(pathToFileURL(path.join(DIST, file)).href);
const [{ createWorld }, { resolveConfig }, { createConnections }, keysMod] =
  await Promise.all([
    load('index.js'),
    load('config.js'),
    load('redis.js'),
    load('keys.js'),
  ]).catch(() => {
    console.error('prune: dist/ is missing; run `pnpm build` first');
    process.exit(2);
  });
const { retentionInventory } = await load('storage/retention.js');

const config = resolveConfig({ url, keyPrefix: prefix, skipWorkers: true });
const connections = createConnections(config);
const ctx = {
  config,
  redis: connections.redis,
  keys: keysMod.createKeys(prefix),
  signals: connections.signals,
  now: () => Date.now(),
};
const world = args.apply
  ? createWorld({ url, keyPrefix: prefix, skipWorkers: true })
  : undefined;

const counts = {
  examined: 0,
  active: 0,
  terminal: 0,
  beforeCutoff: 0,
  expired: 0,
  purgePending: 0,
  purgeDone: 0,
  unresolved: 0,
  legacyZeroRetention: 0,
  selected: 0,
};
const summary = {
  requested: 0,
  deleted: 0,
  alreadyDeleted: 0,
  skipped: 0,
  notCreated: 0,
  notFound: 0,
  failed: 0,
};
const failures = {};

async function apply(batch) {
  if (batch.length === 0) return;
  const result = await world.runs.deleteDataMany({ runIds: batch });
  for (const [name, value] of Object.entries(result.summary)) {
    summary[name] += value;
  }
  for (const entry of result.results) {
    if (entry.outcome !== 'failed') continue;
    const key = `${entry.code}${entry.retryable ? ' (retryable)' : ''}`;
    failures[key] = (failures[key] ?? 0) + 1;
  }
}

let cursor = args.cursor ?? null;
let exitCode = 0;
try {
  while (counts.examined < limit) {
    const page = await retentionInventory(ctx, {
      cursor,
      limit: Math.min(PAGE, limit - counts.examined),
    });
    const batch = [];
    for (const row of page.rows) {
      counts.examined++;
      if (row.purge === 'pending') counts.purgePending++;
      if (row.purge === 'done') counts.purgeDone++;
      if (row.purge === 'unresolved') counts.unresolved++;
      if (row.expiredAt !== undefined) counts.expired++;
      // Asked for zero retention before this version: its data was kept.
      if (
        row.retentionAttribute === '0' &&
        row.retention !== '0' &&
        row.expiredAt === undefined
      ) {
        counts.legacyZeroRetention++;
      }
      if (!TERMINAL.has(row.status)) {
        counts.active++;
        continue;
      }
      counts.terminal++;
      if (before === undefined) continue;
      if (row.completedAt === undefined || !(row.completedAt < before))
        continue;
      counts.beforeCutoff++;
      // Deleted already, cleanup included: nothing to do.
      if (row.purge === 'done') continue;
      counts.selected++;
      batch.push(row.runId);
      if (args.apply && batch.length === BATCH) await apply(batch.splice(0));
    }
    if (args.apply) await apply(batch);
    cursor = page.cursor;
    if (cursor === null) break;
  }
  if (summary.failed > 0) exitCode = 1;
  const report = {
    mode: args.apply ? 'apply' : 'dry-run',
    prefix,
    before: before === undefined ? null : new Date(before).toISOString(),
    counts,
    ...(args.apply && { summary, failures }),
    nextCursor: cursor,
  };
  console.log(JSON.stringify(report, null, 2));
} finally {
  await world?.close();
  await connections.close();
}
process.exit(exitCode);
