import { randomUUID } from 'node:crypto';
import { createLogLimiter } from '@workflow/utils';
import {
  getQueueTopicPrefix,
  getRunQueueNamespace,
  resolveQueueNamespace,
  type Storage,
  type ValidQueueName,
  type WorkflowRunWithoutData,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { NO_DIAGNOSTICS } from '../diagnostics.js';
import { QUEUE_RECOVERY_LEASE } from '../lua/queue.js';
import { evalScript, monotonicNow, unwrapReply } from '../redis.js';
import { enqueueMessage } from './queue.js';

/** Active runs one page of a sweep reads. */
export const RECOVERY_PAGE_SIZE = 100;
/** The pause between two pages, so a sweep never holds Redis for long. */
const PAGE_PAUSE_MS = 25;
/** The coordinator's lease, renewed with every page. */
export const RECOVERY_LEASE_MS = 30_000;

/** How a sweep ended, for `start()` and tests. */
export interface SweepResult {
  /**
   * `swept`: this process read every active run. `busy`: another process
   * holds the sweep. `later`: one finished less than an interval ago (a
   * periodic sweep only). `lost`: this process's lease lapsed, and whoever
   * takes it over resumes from the stored cursor. `stopped`: `close()` or
   * an error ended it; the cursor is kept.
   */
  status: 'swept' | 'busy' | 'later' | 'lost' | 'stopped';
  /** Recovery wakes this process wrote. */
  recovered: number;
}

export interface Recovery {
  /** One sweep now; `force` ignores the interval since the last one. */
  sweep(force: boolean): Promise<SweepResult>;
  /** Starts the periodic sweep (`recoveryIntervalMs`). Idempotent. */
  start(): void;
  /**
   * Stops sweeping at once: a sweep in progress sends no wake after this
   * call, and stops before its next read. Resolves once it stopped,
   * keeping its cursor for whoever sweeps next. Idempotent.
   */
  close(): Promise<void>;
  /** When this process last finished a sweep (monotonic clock). */
  lastSweptAt(): number | undefined;
}

/**
 * Wakes the active runs whose recorded work no wake covers: a producer
 * that stopped between its write (`run_created`, a step's outcome, a hook
 * resume, a forced claim of another run's hook) and its send, or a run
 * written before generations existed (reconciled once). Runs whose work is
 * covered, suspended on a hook or a timer, parked, or finished get
 * nothing: the comparison is atomic with the write (`QUEUE_ENQUEUE`), so
 * concurrent sweeps add at most one wake per uncovered generation.
 *
 * A sweep reads the active runs in id order, one bounded page at a time,
 * under a shared lease with a stored cursor, up to the greatest run id
 * that existed when it began. Each wake goes to the run's
 * recorded queue namespace and, through the queue, to its deployment.
 */
export function createRecovery(
  ctx: WorldContext,
  runs: Pick<Storage['runs'], 'list'>
): Recovery {
  const { config, keys, redis } = ctx;
  const diagnostics = ctx.diagnostics ?? NO_DIAGNOSTICS;
  const logFailure = createLogLimiter();
  let closed = false;
  let sweptAt: number | undefined;
  let timer: NodeJS.Timeout | undefined;
  let sweeping: Promise<SweepResult> | undefined;

  const lease = async (
    op: string,
    token: string,
    ...rest: (string | number)[]
  ) =>
    String(
      unwrapReply(
        QUEUE_RECOVERY_LEASE,
        await evalScript(
          redis,
          QUEUE_RECOVERY_LEASE,
          [],
          [keys.prefix, op, token, RECOVERY_LEASE_MS, ...rest]
        )
      )[0]
    );

  const warn = (message: string, error: unknown) =>
    logFailure((failuresSinceLastLog) =>
      console.warn(`[better-world-redis] ${message}`, {
        error: error instanceof Error ? error.name : 'unknown',
        failuresSinceLastLog,
      })
    );

  /** Writes a recovery wake unless the run's work is covered; true if written. */
  async function recover(
    run: WorkflowRunWithoutData,
    defaultNamespace: string | undefined
  ): Promise<boolean> {
    const namespace =
      getRunQueueNamespace(run.executionContext) ?? defaultNamespace;
    const queueName = `${getQueueTopicPrefix('workflow', namespace)}${run.workflowName}`;
    // A plain wake, stamped with the run's spec version as the SDK's own
    // wakes are; never `recovery: true` (the queue lost nothing).
    const reply = await enqueueMessage(
      ctx,
      queueName as ValidQueueName,
      {
        runId: run.runId,
        ...(typeof run.specVersion === 'number' && {
          runSpecVersion: run.specVersion,
        }),
      },
      undefined,
      config.recoveryGraceMs
    );
    return String(reply[2]) === 'recovered';
  }

  async function sweepOnce(force: boolean): Promise<SweepResult> {
    const token = randomUUID();
    let recovered = 0;
    const acquired = (await evalScript(
      redis,
      QUEUE_RECOVERY_LEASE,
      [],
      [keys.prefix, 'acquire', token, RECOVERY_LEASE_MS, force ? '1' : '0']
    )) as unknown[];
    const [status, stored, bound] = unwrapReply(QUEUE_RECOVERY_LEASE, acquired);
    if (status !== 'acquired') {
      return { status: status === 'busy' ? 'busy' : 'later', recovered };
    }
    let cursor = String(stored ?? '');
    // The greatest run id this sweep reads, fixed when it began: runs
    // created since wait for the next sweep, so steady arrivals never keep
    // one from finishing.
    const upper = String(bound ?? '');
    try {
      // Validated once: a bad WORKFLOW_QUEUE_NAMESPACE fails the sweep, not every run.
      const defaultNamespace = resolveQueueNamespace();
      getQueueTopicPrefix('workflow', defaultNamespace);
      for (;;) {
        if (closed) {
          await lease('release', token);
          return { status: 'stopped', recovered };
        }
        const page = await runs.list({
          status: ['pending', 'running'],
          resolveData: 'none',
          pagination: {
            cursor: cursor || undefined,
            limit: RECOVERY_PAGE_SIZE,
            sortOrder: 'asc',
          },
        });
        const beyond = page.data.findIndex((run) => run.runId > upper);
        const reached = beyond >= 0;
        const active = reached ? page.data.slice(0, beyond) : page.data;
        const pipeline = redis.pipeline();
        for (const run of active) {
          pipeline.hmget(keys.orchestration(run.runId), 'wgen', 'cgen');
        }
        const generations = (await pipeline.exec()) ?? [];
        for (const [i, run] of active.entries()) {
          // Closed while this page was read or written: nothing more. The
          // cursor still names this page, so the next sweep repeats it.
          if (closed) {
            await lease('release', token);
            return { status: 'stopped', recovered };
          }
          const [error, reply] = generations[i] ?? [];
          if (error) throw error;
          const [wgen, cgen] = reply as (string | null)[];
          // Read without the lock to skip covered runs cheaply; the write
          // compares again.
          if (wgen !== null && Number(wgen) <= Number(cgen ?? 0)) continue;
          try {
            if (await recover(run, defaultNamespace)) recovered++;
          } catch (error) {
            warn(`failed to recover run ${run.runId}`, error);
          }
        }
        if (reached || !page.hasMore || !page.cursor) {
          const finished = await lease(
            'finish',
            token,
            config.recoveryIntervalMs
          );
          return {
            status: finished === 'finished' ? 'swept' : 'lost',
            recovered,
          };
        }
        cursor = page.cursor;
        if ((await lease('renew', token, cursor)) !== 'renewed') {
          return { status: 'lost', recovered };
        }
        await new Promise((resolve) => setTimeout(resolve, PAGE_PAUSE_MS));
      }
    } catch (error) {
      // close() drops a sweep whose connection went away.
      if (!closed) {
        warn('run recovery sweep failed; the next sweep resumes it', error);
      }
      await lease('release', token).catch(() => {});
      return { status: 'stopped', recovered };
    }
  }

  function sweep(force: boolean): Promise<SweepResult> {
    if (closed) return Promise.resolve({ status: 'stopped', recovered: 0 });
    // One sweep per process at a time: a periodic one shares the sweep in
    // progress, a forced one (start()) runs after it.
    if (sweeping && !force) return sweeping;
    const current: Promise<SweepResult> = (sweeping ?? Promise.resolve())
      .then(() => sweepOnce(force))
      .catch((error): SweepResult => {
        warn('run recovery sweep failed', error);
        return { status: 'stopped', recovered: 0 };
      })
      .then((result) => {
        diagnostics.count('recovery.sweeps', { status: result.status });
        if (result.recovered > 0) {
          diagnostics.count('recovery.recovered', undefined, result.recovered);
        }
        if (result.status === 'swept') sweptAt = monotonicNow();
        return result;
      })
      .finally(() => {
        if (sweeping === current) sweeping = undefined;
      });
    sweeping = current;
    return current;
  }

  return {
    sweep,
    start() {
      if (closed || timer || config.recoveryIntervalMs === 0) return;
      timer = setInterval(() => {
        void sweep(false);
      }, config.recoveryIntervalMs);
      timer.unref();
    },
    async close() {
      closed = true;
      clearInterval(timer);
      await sweeping;
    },
    lastSweptAt: () => sweptAt,
  };
}
