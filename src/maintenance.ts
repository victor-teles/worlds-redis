import { createLogLimiter } from '@workflow/utils';
import type { WorldContext } from './context.js';
import { NO_DIAGNOSTICS } from './diagnostics.js';
import {
  HOOK_MAINTENANCE_SOURCE,
  MAINTENANCE_PAGE_LIMIT,
} from './lua/hooks.js';
import { PURGE_PAGE_LIMIT } from './lua/retention.js';
import { evalScript, luaScript, unwrapReply } from './redis.js';
import { purgeMaintenancePage } from './storage/retention.js';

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
 * copies of runs whose data expired (zero retention or `deleteDataMany`),
 * removed in bounded pages (see `lua/retention.ts`).
 */
export type MaintenanceTask = 'cleanup' | 'expire' | 'backfill' | 'purge';

const TASKS: readonly MaintenanceTask[] = [
  'cleanup',
  'expire',
  'backfill',
  'purge',
];

/** One script call: at most `MAINTENANCE_PAGE_LIMIT` items examined. */
export interface MaintenancePage {
  task: MaintenanceTask;
  examined: number;
  /** Waits, hooks, stray index entries or payload copies deleted. */
  removed: number;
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
  const diagnostics = ctx.diagnostics ?? NO_DIAGNOSTICS;
  const logFailure = createLogLimiter();
  let closed = false;
  let started = false;
  let timer: NodeJS.Timeout | undefined;
  let running: Promise<unknown> = Promise.resolve();

  async function page(task: MaintenanceTask) {
    if (task === 'purge') {
      return { task, ...(await purgeMaintenancePage(ctx, PURGE_PAGE_LIMIT)) };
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
    const pages: MaintenancePage[] = [];
    const pending = new Set(TASKS);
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
        if (!more) pending.delete(task);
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
