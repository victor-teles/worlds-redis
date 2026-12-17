import { createLogLimiter } from '@workflow/utils';
import { getQueueTopicPrefix, resolveQueueNamespace } from '@workflow/world';
import type { WorldContext } from './context.js';
import { NO_DIAGNOSTICS } from './diagnostics.js';
import {
  HOOK_MAINTENANCE_SOURCE,
  MAINTENANCE_PAGE_LIMIT,
} from './lua/hooks.js';
import { PURGE_PAGE_LIMIT } from './lua/retention.js';
import { evalScript, luaScript, unwrapReply } from './redis.js';
import { purgeMaintenancePage, runRetentionPage } from './storage/retention.js';

const HOOK_MAINTENANCE = luaScript(
  'hooks.maintain',
  ...HOOK_MAINTENANCE_SOURCE
);

/** How often a consuming process looks for maintenance work when idle. */
export const MAINTENANCE_INTERVAL_MS = 10_000;
/** The pause between two turns while work remains. */
export const MAINTENANCE_BUSY_PAUSE_MS = 50;
/** Pages (script calls) in one turn at most. */
export const MAINTENANCE_PAGES_PER_TURN = 8;
/** How long a finished backfill pass rests before the next one. */
export const BACKFILL_INTERVAL_MS = 24 * 60 * 60 * 1000;

/**
 * `cleanup`: the waits and hooks finished runs still hold. `expire`:
 * retained hooks past their retention. `backfill`: hooks of finished runs
 * that neither index covers (see `lua/hooks.ts`). `purge`: the payload
 * copies of runs whose data expired (zero retention, `deleteDataMany` or
 * `deleteData`), removed in bounded pages (see `lua/retention.ts`).
 *
 * Only with a deletion setting (`retention` in `config.ts`, see
 * `lua/run-retention.ts`): `deleteData` expires the payloads of runs
 * finished `deleteDataAfterMs` ago; `deleteRuns` deletes runs finished
 * `deleteRunAfterMs` ago whole; `finishedBackfill` indexes runs finished
 * before any process had a setting on.
 */
export type MaintenanceTask =
  | 'cleanup'
  | 'expire'
  | 'backfill'
  | 'purge'
  | 'deleteData'
  | 'deleteRuns'
  | 'finishedBackfill';

/** One script call: at most `MAINTENANCE_PAGE_LIMIT` items examined. */
export interface MaintenancePage {
  task: MaintenanceTask;
  examined: number;
  /**
   * Waits, hooks, stray index entries or payload copies deleted; for
   * `deleteData`, runs whose payloads expired; for `deleteRuns`, runs
   * deleted whole.
   */
  removed: number;
  /**
   * `deleteData` and `deleteRuns`: runs kept because a stream they name is
   * not provably their own, looked at again later.
   */
  unresolved?: number;
}

export interface MaintenanceTurn {
  /**
   * `idle`: nothing is due now. `more`: work remains; call again.
   * `stopped`: the World is closing, and the rest resumes from Redis.
   */
  status: 'idle' | 'more' | 'stopped';
  pages: MaintenancePage[];
}

export interface Maintenance {
  /** One page of one task. */
  page(task: MaintenanceTask): Promise<MaintenancePage & { more: boolean }>;
  /**
   * One bounded turn: up to `MAINTENANCE_PAGES_PER_TURN` pages across the
   * tasks with work. Turns of one process run one at a time.
   */
  turn(): Promise<MaintenanceTurn>;
  /** Starts the periodic turns of a consuming process. Idempotent. */
  start(): void;
  /**
   * Stops at once: no page starts after this call. Resolves once a page
   * in progress settled. Idempotent.
   */
  close(): Promise<void>;
}

/**
 * Bounded hook and run maintenance. Every page revalidates what it deletes
 * in the script that deletes it, and keeps its progress in Redis, so any
 * number of processes can run it at once, stop between pages, and resume
 * after a restart.
 */
export function createMaintenance(ctx: WorldContext): Maintenance {
  const { keys, redis } = ctx;
  const { deleteDataAfterMs, deleteRunAfterMs } = ctx.config.retention;
  // A run the backfill indexes is due in the same turn, and the purge
  // follows the payloads `deleteData` expires (and comes back for them).
  const tasks: MaintenanceTask[] = ['cleanup', 'expire', 'backfill'];
  if (deleteDataAfterMs !== undefined || deleteRunAfterMs !== undefined) {
    tasks.push('finishedBackfill');
  }
  if (deleteDataAfterMs !== undefined) tasks.push('deleteData');
  if (deleteRunAfterMs !== undefined) tasks.push('deleteRuns');
  tasks.push('purge');
  const gatePrefixes = workflowQueuePrefixes();
  const diagnostics = ctx.diagnostics ?? NO_DIAGNOSTICS;
  const logFailure = createLogLimiter();
  let closed = false;
  let started = false;
  let announced = false;

  /**
   * One line, once, when this process first runs a deletion setting. On
   * stderr, as every log line of this World: a CLI that loads it
   * (`workflow health --json`) prints its answer on stdout.
   */
  function announce() {
    if (announced) return;
    announced = true;
    const settings = [
      deleteDataAfterMs !== undefined &&
        `the payloads of finished runs ${duration(deleteDataAfterMs)} after they finished (deleteDataAfterMs)`,
      deleteRunAfterMs !== undefined &&
        `finished runs whole ${duration(deleteRunAfterMs)} after they finished (deleteRunAfterMs)`,
    ].filter(Boolean);
    if (settings.length === 0) return;
    console.warn(
      `[better-world-redis] maintenance deletes ${settings.join(', and ')}; any maintaining process with a shorter setting deletes sooner`
    );
  }
  let timer: NodeJS.Timeout | undefined;
  let running: Promise<unknown> = Promise.resolve();

  async function page(
    task: MaintenanceTask
  ): Promise<MaintenancePage & { more: boolean }> {
    if (task === 'purge') {
      return { task, ...(await purgeMaintenancePage(ctx, PURGE_PAGE_LIMIT)) };
    }
    if (
      task === 'deleteData' ||
      task === 'deleteRuns' ||
      task === 'finishedBackfill'
    ) {
      const afterMs =
        task === 'deleteData' ? deleteDataAfterMs : deleteRunAfterMs;
      if (task !== 'finishedBackfill' && afterMs === undefined) {
        throw new Error(`Maintenance task ${task} needs its setting`);
      }
      const { unresolved, ...done } = await runRetentionPage(ctx, {
        task:
          task === 'deleteData'
            ? 'data'
            : task === 'deleteRuns'
              ? 'runs'
              : 'backfill',
        afterMs: afterMs ?? 0,
        restMs: BACKFILL_INTERVAL_MS,
        budget: PURGE_PAGE_LIMIT,
        gatePrefixes,
      });
      return task === 'finishedBackfill'
        ? { task, ...done }
        : { task, ...done, unresolved };
    }
    const [examined, removed, more] = unwrapReply(
      HOOK_MAINTENANCE,
      await evalScript(
        redis,
        HOOK_MAINTENANCE,
        [],
        [
          keys.prefix,
          task,
          ctx.now(),
          MAINTENANCE_PAGE_LIMIT,
          BACKFILL_INTERVAL_MS,
        ]
      )
    );
    return {
      task,
      examined: Number(examined),
      removed: Number(removed),
      more: Number(more) === 1,
    };
  }

  async function turnOnce(): Promise<MaintenanceTurn> {
    announce();
    const pages: MaintenancePage[] = [];
    const pending = new Set(tasks);
    while (pending.size > 0 && pages.length < MAINTENANCE_PAGES_PER_TURN) {
      for (const task of [...pending]) {
        if (closed) return { status: 'stopped', pages };
        if (pages.length === MAINTENANCE_PAGES_PER_TURN) break;
        const { more, ...done } = await page(task);
        pages.push(done);
        diagnostics.count('maintenance.pages', { task });
        if (done.removed > 0) {
          diagnostics.count('maintenance.removed', { task }, done.removed);
        }
        if (done.unresolved) {
          diagnostics.count(
            'maintenance.unresolved',
            { task },
            done.unresolved
          );
        }
        if (!more) pending.delete(task);
        // Payloads it just expired are the purge's to delete.
        if (task === 'deleteData' && done.removed > 0) pending.add('purge');
      }
    }
    return { status: pending.size > 0 ? 'more' : 'idle', pages };
  }

  function turn(): Promise<MaintenanceTurn> {
    const current = running.then(
      () => turnOnce(),
      () => turnOnce()
    );
    running = current.catch(() => {});
    return current;
  }

  function schedule(delayMs: number) {
    if (closed) return;
    timer = setTimeout(async () => {
      timer = undefined;
      let next = MAINTENANCE_INTERVAL_MS;
      try {
        if ((await turn()).status === 'more') next = MAINTENANCE_BUSY_PAUSE_MS;
      } catch (error) {
        if (!closed) {
          diagnostics.count('maintenance.failures');
          logFailure((failuresSinceLastLog) =>
            console.warn(
              '[better-world-redis] maintenance failed; the next turn resumes it',
              { error: String(error), failuresSinceLastLog }
            )
          );
        }
      }
      schedule(next);
    }, delayMs);
    timer.unref();
  }

  return {
    page,
    turn,
    start() {
      if (closed || started) return;
      started = true;
      schedule(0);
    },
    async close() {
      closed = true;
      clearTimeout(timer);
      await running;
    },
  };
}

/** `ms` in the largest whole unit (`7d`, `36h`, `90m`, `61s`, or ms). */
function duration(ms: number): string {
  for (const [unit, size] of [
    ['d', 86_400_000],
    ['h', 3_600_000],
    ['m', 60_000],
    ['s', 1_000],
  ] as const) {
    if (ms % size === 0) return `${ms / size}${unit}`;
  }
  return `${ms}ms`;
}

/**
 * The workflow queue prefixes of this process (its configured namespace
 * and the default): a run whose creation recorded none has its gates
 * there. A namespace that does not parse adds nothing.
 */
function workflowQueuePrefixes(): string[] {
  const prefixes = new Set<string>([getQueueTopicPrefix('workflow')]);
  try {
    prefixes.add(getQueueTopicPrefix('workflow', resolveQueueNamespace()));
  } catch {
    // The recovery sweep reports an invalid namespace.
  }
  return [...prefixes];
}
