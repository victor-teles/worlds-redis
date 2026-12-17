import type {
  DeleteRunDataResult,
  DeleteRunsDataRequest,
  DeleteRunsDataResult,
} from '@workflow/world';
import { DeleteRunsDataRequestSchema } from '@workflow/world';
import type { WorldContext } from '../context.js';
import { badRequest } from '../errors.js';
import {
  DELETE_DATA_SOURCE,
  INVENTORY_SOURCE,
  PURGE_MAINTENANCE_SOURCE,
  PURGE_PAGE_LIMIT,
} from '../lua/retention.js';
import { RUN_RETENTION_SOURCE } from '../lua/run-retention.js';
import { evalScript, luaScript, unwrapReply, writeOnce } from '../redis.js';

const DELETE_DATA = luaScript('retention.deleteData', ...DELETE_DATA_SOURCE);
const PURGE_MAINTENANCE = luaScript(
  'retention.purge',
  ...PURGE_MAINTENANCE_SOURCE
);
const INVENTORY = luaScript('retention.inventory', ...INVENTORY_SOURCE);
const RUN_RETENTION = luaScript('retention.settings', ...RUN_RETENTION_SOURCE);

/**
 * Script calls one request spends on one run at most. A run with more left
 * keeps its progress in Redis and is answered `failed` with a retryable
 * code; maintenance (or the next request) finishes it.
 */
export const DELETE_CALLS_PER_RUN = 16;

/** A run id this World can have stored: no key separators to escape. */
const STORABLE_RUN_ID = /^[^\s{}]{1,256}$/;

/** `failed` codes of `deleteDataMany`. */
export const DELETE_FAILURE = {
  /** A stream name of the run is not provably its own: nothing changed. */
  ambiguous: 'stream_ownership_unproven',
  /** Cleanup finished but kept bytes it could not prove the run's own. */
  unresolved: 'stream_ownership_unproven',
  /** Work remains; its progress is stored. Retry. */
  more: 'deletion_in_progress',
  /** Redis or the script failed. Retry. */
  error: 'internal_error',
} as const;

export interface RetentionStorage {
  deleteDataMany(request: DeleteRunsDataRequest): Promise<DeleteRunsDataResult>;
}

/** One inventory row (see `INVENTORY_SOURCE`): metadata only, never payloads. */
export interface RetentionInventoryRow {
  runId: string;
  status: string;
  completedAt: number | undefined;
  expiredAt: number | undefined;
  /** `'0'` when created with zero retention by this version or later. */
  retention: string | undefined;
  /** The stored `$retention` attribute, if any. */
  retentionAttribute: string | undefined;
  purge: 'pending' | 'done' | 'unresolved' | undefined;
}

export interface RetentionInventoryPage {
  rows: RetentionInventoryRow[];
  /** The next page's cursor (an exclusive run id), or `null` at the end. */
  cursor: string | null;
}

/** One bounded page of the purge maintenance task. */
export async function purgeMaintenancePage(
  ctx: WorldContext,
  budget: number
): Promise<{ examined: number; removed: number; more: boolean }> {
  const [examined, removed, more] = unwrapReply(
    PURGE_MAINTENANCE,
    await evalScript(
      ctx.redis,
      PURGE_MAINTENANCE,
      [],
      [ctx.keys.prefix, ctx.now(), budget]
    )
  );
  return {
    examined: Number(examined),
    removed: Number(removed),
    more: Number(more) === 1,
  };
}

/**
 * One bounded page of a deletion setting's task (`lua/run-retention.ts`):
 * `data` and `runs` with their setting in ms, `backfill` with how long a
 * complete pass rests. `gatePrefixes`: queue prefixes whose run gates a
 * full deletion removes besides the run's recorded one.
 */
export async function runRetentionPage(
  ctx: WorldContext,
  page: {
    task: 'data' | 'runs' | 'backfill';
    afterMs: number;
    restMs: number;
    budget: number;
    gatePrefixes: readonly string[];
  }
): Promise<{
  examined: number;
  removed: number;
  more: boolean;
  unresolved: number;
}> {
  const [examined, removed, more, unresolved] = unwrapReply(
    RUN_RETENTION,
    await evalScript(
      ctx.redis,
      RUN_RETENTION,
      [],
      [
        ctx.keys.prefix,
        page.task,
        ctx.now(),
        page.budget,
        page.afterMs,
        page.restMs,
        ...page.gatePrefixes,
      ]
    )
  );
  return {
    examined: Number(examined),
    removed: Number(removed),
    more: Number(more) === 1,
    unresolved: Number(unresolved),
  };
}

/** One page of runs in id order, for operators (`scripts/prune.mjs`). */
export async function retentionInventory(
  ctx: WorldContext,
  options: { cursor?: string | null; limit: number }
): Promise<RetentionInventoryPage> {
  const limit = Math.min(1000, Math.max(1, Math.trunc(options.limit)));
  const [next, ...rows] = unwrapReply(
    INVENTORY,
    await evalScript(
      ctx.redis,
      INVENTORY,
      [],
      [ctx.keys.prefix, options.cursor ?? '', limit]
    )
  );
  const text = (value: unknown) =>
    value === undefined || value === null || String(value) === ''
      ? undefined
      : String(value);
  const ms = (value: unknown) => {
    const t = text(value);
    return t === undefined ? undefined : Number(t);
  };
  return {
    cursor: text(next) ?? null,
    rows: (rows as unknown[][]).map((row) => ({
      runId: String(row[0]),
      status: String(row[1]),
      completedAt: ms(row[2]),
      expiredAt: ms(row[3]),
      retention: text(row[4]),
      retentionAttribute: text(row[5]),
      purge: text(row[6]) as RetentionInventoryRow['purge'],
    })),
  };
}

/**
 * `runs.deleteDataMany`: each run's deletion is one or more bounded script
 * calls (`DELETE_DATA_SOURCE` in `lua/retention.ts`), the runs one after
 * another, in request order.
 */
export function createRetentionStorage(ctx: WorldContext): RetentionStorage {
  const { keys, redis } = ctx;

  async function step(runId: string): Promise<unknown[]> {
    return unwrapReply(
      DELETE_DATA,
      await writeOnce(
        DELETE_DATA.name,
        evalScript(
          redis,
          DELETE_DATA,
          [],
          [keys.prefix, runId, ctx.now(), PURGE_PAGE_LIMIT]
        )
      )
    );
  }

  async function deleteOne(runId: string): Promise<DeleteRunDataResult> {
    if (!STORABLE_RUN_ID.test(runId) || /[\uD800-\uDFFF]/u.test(runId))
      return { runId, outcome: 'not_found' };
    for (let call = 0; call < DELETE_CALLS_PER_RUN; call++) {
      const [state, detail] = (await step(runId)).map(String);
      switch (state) {
        case 'deleted':
        case 'already_deleted':
        case 'not_created':
        case 'not_found':
          return { runId, outcome: state };
        case 'skipped':
          return {
            runId,
            outcome: 'skipped',
            reason: 'run_not_terminal',
            status: detail ?? 'unknown',
          };
        case 'ambiguous':
        case 'unresolved':
          return {
            runId,
            outcome: 'failed',
            code: DELETE_FAILURE[state],
            retryable: false,
          };
        case 'more':
          continue;
        default:
          throw new Error(`Unexpected deletion state ${JSON.stringify(state)}`);
      }
    }
    return {
      runId,
      outcome: 'failed',
      code: DELETE_FAILURE.more,
      retryable: true,
    };
  }

  return {
    async deleteDataMany(request) {
      const parsed = DeleteRunsDataRequestSchema.safeParse(request);
      if (!parsed.success) {
        throw badRequest(
          `Invalid deleteDataMany request: ${parsed.error.issues[0]?.message ?? 'invalid'}`
        );
      }
      const { runIds } = parsed.data;
      const results: DeleteRunDataResult[] = [];
      for (const runId of runIds) {
        try {
          results.push(await deleteOne(runId));
        } catch {
          // A Redis error can include command arguments or connection details.
          console.error('[better-world-redis] run data deletion failed, retry');
          results.push({
            runId,
            outcome: 'failed',
            code: DELETE_FAILURE.error,
            retryable: true,
          });
        }
      }
      const count = (outcome: DeleteRunDataResult['outcome']) =>
        results.filter((result) => result.outcome === outcome).length;
      return {
        summary: {
          requested: runIds.length,
          deleted: count('deleted'),
          alreadyDeleted: count('already_deleted'),
          skipped: count('skipped'),
          notCreated: count('not_created'),
          notFound: count('not_found'),
          failed: count('failed'),
        },
        results,
      };
    },
  };
}
