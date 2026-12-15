import { randomBytes } from 'node:crypto';
import { WorkflowWorldError } from '@workflow/errors';
import {
  createLogLimiter,
  isQueueAuthRefusal,
  QUEUE_AUTH_HEADER,
} from '@workflow/utils';
import {
  getQueueTopicPrefix,
  QUEUE_MIN_STEP_REDELIVERY_SPAN_MS,
  resolveQueueNamespace,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { type ConsumerState, NO_DIAGNOSTICS } from '../diagnostics.js';
import {
  CLAIMED_FIELDS,
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_HANDOFF,
  QUEUE_PARK,
  QUEUE_RELEASE,
  QUEUE_REPAIR,
  QUEUE_REQUEUE,
} from '../lua/queue.js';
import {
  evalScript,
  evalScriptBuffer,
  type LuaScript,
  monotonicNow,
  type ScriptArg,
  settlesBy,
  unwrapReply,
  writeOnce,
} from '../redis.js';
import {
  createHttpTransport,
  createLoopbackProbe,
  deliveryUrl,
  describeError,
  directBaseUrl,
  discardBody,
  neverConnected,
  noBaseUrlError,
  OversizedAnswerError,
  type QueueAuthKey,
  readAnswerText,
  resolveBaseUrl,
} from './delivery.js';
import {
  ATTEMPT_HEADER,
  CREATED_AT_HEADER,
  DELIVERY_COUNT_HEADER,
  type HandlerAnswer,
  INVOCATION_STARTED_AT_HEADER,
  MESSAGE_ID_HEADER,
  NON_FINITE_TIMEOUT_SECONDS,
  parseHandlerAnswer,
  QUEUE_NAME_HEADER,
  type Targets,
} from './handler.js';
import type { FailureReason, ParkReason } from './parked.js';

/**
 * Most coalesced re-runs one hold of a run's gate makes (rule 19), as
 * world-vercel bounds them. Past it the message is handed off, and its
 * next delivery covers the wakes still pending.
 */
export const MAX_COALESCED_RERUNS = 32;

/**
 * Handoffs counted as such per message; past it a `{ timeoutSeconds: 0 }`
 * counts as an attempt, so a handler that hands off forever is bounded.
 */
export const MAX_HANDOFFS = 10_000;

/**
 * The most counted deliveries (`attempt`) of one message, since it was
 * enqueued or last redriven, before it is parked: a guard against a
 * message that fails forever. The runtime's own delivery cap is far below
 * it.
 */
export const MAX_DELIVERY_ATTEMPTS = 256;

/** Auth refusals of one message, with an unchanged key, before it is parked. */
export const MAX_QUEUE_AUTH_REFUSALS = 5;

/** Refusals retried at once because the key in Redis changed. */
export const MAX_UNCOUNTED_KEY_ROTATIONS = 16;

/**
 * Deliveries of one message that never reached its target (connection
 * refused, unknown host, no base URL) before it is parked. Not attempts:
 * they ran nothing.
 */
export const MAX_PRECONNECT_FAILURES = 64;

const LINEAR_RETRY_DELIVERIES = 32;
const LINEAR_RETRY_DELAY_MS = 5_000;
const MAX_RETRY_DELAY_MS = 60_000;

/**
 * The least delay before redelivering a spec 9+ step message that
 * exhausted a budget inside its minimum redelivery span: its retries keep
 * counting, but an exhausted message never spins (a `{ timeoutSeconds: 0 }`
 * answer past the cap would otherwise come back at once).
 */
export const EXHAUSTED_STEP_RETRY_DELAY_MS = MAX_RETRY_DELAY_MS;

/**
 * The delay before retrying a message whose `failures`-th delivery failed:
 * 5 s for the first 32, then doubling up to a minute, as world-local does.
 * The {@link MAX_DELIVERY_ATTEMPTS} deliveries of a message that keeps
 * failing then span hours, more than `QUEUE_MIN_STEP_REDELIVERY_SPAN_MS`
 * (rule 20; `test/queue-backoff.test.ts` sums the schedule).
 */
export function retryDelayMs(failures: number): number {
  if (failures <= LINEAR_RETRY_DELIVERIES) return LINEAR_RETRY_DELAY_MS;
  return Math.min(
    MAX_RETRY_DELAY_MS,
    LINEAR_RETRY_DELAY_MS * 2 ** (failures - LINEAR_RETRY_DELIVERIES)
  );
}

/** Due messages one claim looks at, at most. */
const CLAIM_SCAN_LIMIT = 200;
const PREFIX_LIMIT = 32;
const REPAIR_PAGE_MS = 25;
const REPAIR_INTERVAL_MS = 1_000;

/** A claimed message, as `QUEUE_CLAIM` returns it. */
interface Claimed {
  id: string;
  lease: string;
  queue: string;
  prefix: string;
  body: Buffer;
  createdAt: number;
  deliveries: number;
  handoffs: number;
  reruns: number;
  failures: number;
  authRefusals: number;
  connectFailures: number;
  /** Counter values at the message's last redrive: its budgets start there. */
  attemptBase: number;
  refusalBase: number;
  connectBase: number;
  headers: Record<string, string>;
  gate: string;
  singleOrchestrator: boolean;
  rerun: boolean;
  /**
   * When this claim began the hold of the run's gate, by this process's
   * clock (the runtime compares it with its own): `invocationStartedAt`,
   * the same for every coalesced re-run of the claim.
   */
  holdStartedAt: number;
  consumed: boolean;
  rerunResume: string;
  /** Whether the message is an `invoke` request; read from the body once. */
  invocation?: boolean;
  /** Whether the message is a step's execution message; read once. */
  step?: boolean;
}

function text(value: unknown): string {
  if (Buffer.isBuffer(value)) return value.toString('utf8');
  if (value === null || value === undefined) return '';
  return String(value);
}

function parseClaimed(row: unknown[]): Claimed {
  const f = Object.fromEntries(
    CLAIMED_FIELDS.map((name, i) => [name, row[i + 2]])
  ) as Record<(typeof CLAIMED_FIELDS)[number], unknown>;
  const num = (v: unknown) => Number(text(v) || '0');
  const headers = text(f.headers);
  return {
    id: text(row[0]),
    lease: text(row[1]),
    queue: text(f.queue),
    prefix: text(f.prefix),
    body: Buffer.isBuffer(f.body) ? f.body : Buffer.from(text(f.body)),
    createdAt: num(f.createdAt),
    deliveries: num(f.deliveries),
    handoffs: num(f.handoffs),
    reruns: num(f.reruns),
    failures: num(f.failures),
    authRefusals: num(f.authRefusals),
    connectFailures: num(f.connectFailures),
    attemptBase: num(f.attemptBase),
    refusalBase: num(f.refusalBase),
    connectBase: num(f.connectBase),
    headers: headers ? (JSON.parse(headers) as Record<string, string>) : {},
    gate: text(f.gate),
    singleOrchestrator: text(f.so) === '1',
    rerun: text(f.rerun) === '1',
    holdStartedAt: Date.now(),
    consumed: text(f.consumed) === '1',
    rerunResume: text(f.rerunResume),
  };
}

/**
 * The body a delivery sends. After a coalesced re-run or a handoff took
 * the run's waiting wakes, it is the message's own body without its hook
 * resume timing and `wakeEventId` (the first delivery consumed them), and
 * with the timing of a hook wake it absorbed, if any: the runtime measures
 * a resume from the message it handles.
 */
function deliveryBody(message: Claimed, deployment: string): Buffer {
  // A legacy send or a send racing run creation can carry an older build.
  // In strict mode the claim checked the stored run. The SDK trusts a step's
  // cached runContext without a read, so make it load the run on mismatch.
  const checkHint =
    deployment &&
    (message.body.includes('"runContext"') ||
      message.body.includes('"runInput"'));
  if (!message.consumed && !checkHint) return message.body;
  const body = JSON.parse(message.body.toString('utf8')) as Record<
    string,
    unknown
  >;
  if (checkHint && typeof body.runId === 'string') {
    const context = body.runContext as { deploymentId?: string } | undefined;
    if (
      typeof body.stepId === 'string' &&
      context?.deploymentId !== deployment
    ) {
      delete body.runContext;
    }
    const start = body.runInput as { deploymentId?: string } | undefined;
    if (
      typeof start?.deploymentId === 'string' &&
      start.deploymentId !== deployment
    ) {
      start.deploymentId = deployment;
    }
  }
  if (message.consumed) {
    delete body.hookResumeTiming;
    delete body.wakeEventId;
    if (message.rerunResume)
      return Buffer.from(
        JSON.stringify({ ...body, ...JSON.parse(message.rerunResume) })
      );
  }
  return Buffer.from(JSON.stringify(body));
}

function isInvocation(message: Claimed): boolean {
  // JSON.stringify writes no whitespace: a body without this text is no
  // invocation, so most deliveries skip the parse.
  message.invocation ??=
    message.body.includes('"invoke":true') &&
    (JSON.parse(message.body.toString('utf8')) as { invoke?: unknown })
      .invoke === true;
  return message.invocation;
}

/**
 * Whether the message runs a step (`stepId`), which the SDK's minimum
 * redelivery span covers on a spec 9+ run: its run's orchestrator fails the
 * step only once the step's log shows no activity for that long.
 */
function isStepMessage(message: Claimed): boolean {
  message.step ??=
    message.body.includes('"stepId"') &&
    typeof (JSON.parse(message.body.toString('utf8')) as { stepId?: unknown })
      .stepId === 'string';
  return message.step;
}

/** Settles with `work`, or rejects once `signal` aborts, whichever is first. */
function untilAborted<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  work.catch(() => {});
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    work.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      }
    );
  });
}

/**
 * One delivery attempt's outcome, as the failure policy needs it:
 *
 * - `answer`: a 2xx answer, read as the protocol (or invalid).
 * - `http`: a non-2xx answer other than an auth refusal: the handler
 *   failed (or a proxy did); a counted retry.
 * - `auth-refused`: the runtime's marked refusal, before any handler ran.
 * - `unreachable`: the request provably never left (pre-connect).
 * - `uncertain`: the request may have run without an answer: a broken
 *   connection, an interrupted body, or the opt-in delivery deadline (also
 *   while `close()` drains).
 * - `cancelled`: this process gave up the delivery's lease (lost, overdue,
 *   or `close()` past its drain); whoever cancelled it settles it.
 */
type AttemptResult =
  | { kind: 'answer'; answer: HandlerAnswer }
  | { kind: 'http'; status: number }
  | { kind: 'auth-refused' }
  | { kind: 'unreachable'; error: unknown }
  | {
      kind: 'uncertain';
      reason: 'transport' | 'interrupted' | 'deadline';
      error?: unknown;
    }
  | { kind: 'cancelled' };

/**
 * Why this process stopped acting for a lease: `lost` (Redis no longer
 * holds it for this claim), `overdue` (no renewal confirmed in time, so it
 * may have lapsed) or `cancelled` (`close()` gave the message back).
 */
type Relinquished = 'lost' | 'overdue' | 'cancelled';

interface InFlight {
  message: Claimed;
  /** Aborts the delivery's request once this process relinquishes its lease. */
  controller: AbortController;
  /**
   * When the lease may lapse in Redis, by this process's monotonic clock:
   * the dispatch time of its claim (or last confirmed renewal) plus the
   * visibility timeout. Redis computed its expiry no earlier, so a delivery
   * past this point has no authority left, however late a reply arrives.
   */
  deadline: number;
  /** When it was claimed, by this process's monotonic clock. */
  claimedAt: number;
  /** Fires at `deadline`: an event loop stalled past it is caught on return. */
  timer?: NodeJS.Timeout;
  ended?: Relinquished;
  /** A settle script is in flight for this lease. */
  settling: boolean;
  /** Settles once the delivery's own work ended. */
  done: Promise<void>;
}

export interface Worker {
  /** Starts claiming independently of pub/sub. Idempotent. */
  start(): Promise<void>;
  targetsChanged(): void;
  /**
   * Stops claiming, drains active deliveries for `drainTimeoutMs`, then
   * gives back what still runs. Returns by `cleanupBy` (monotonic clock;
   * default: one visibility timeout past the drain deadline). Idempotent.
   */
  close(cleanupBy?: number): Promise<void>;
  /** What `health()` reads: no I/O. */
  state(): ConsumerState;
}

/**
 * This process's consumer: claims due messages (pub/sub wake with a poll
 * fallback), delivers each to its target, settles it with a lease-fenced
 * script, and renews its leases at a third of the visibility timeout.
 *
 * Claims run on an immediate wake, a finishing delivery and the poll
 * timer. A wake that announces a later due time only moves the timer up,
 * and a process with no free slot or nothing to deliver ignores wakes: its
 * poll timer still runs, at the poll interval, and returns lapsed leases.
 */
export function createWorker(
  ctx: WorldContext,
  targets: Targets,
  authKey: QueueAuthKey,
  /** Prefixes with an app route (`registerRoute`). */
  routePrefixes: () => readonly string[] = () => []
): Worker {
  const { config, keys, redis } = ctx;
  const diagnostics = ctx.diagnostics ?? NO_DIAGNOSTICS;
  const prefix = keys.prefix;
  const transport = createHttpTransport();
  const probe = createLoopbackProbe();
  const inflight = new Map<string, InFlight>();

  let started = false;
  let firstPrefix = 0;
  let needsRepair = false;
  let repairing = false;
  let repairTimer: NodeJS.Timeout | undefined;
  let subscriptionTimer: NodeJS.Timeout | undefined;
  /** `close()` began: no new claims, polls, wakes or subscriptions. */
  let closing = false;
  let drainBy = Number.POSITIVE_INFINITY;
  /** `close()` passed its drain deadline: what still runs is given back. */
  let stopping = false;
  let closed: Promise<void> | undefined;
  let unsubscribe: (() => void) | undefined;
  let pollTimer: NodeJS.Timeout | undefined;
  /** When `pollTimer` fires, by this process's clock. */
  let pollAt = Number.POSITIVE_INFINITY;
  /** The earliest due time a delayed wake announced during a claim. */
  let wokenDueAt: number | undefined;
  let heartbeatTimer: NodeJS.Timeout | undefined;
  /** A renewal is in flight: the next tick skips rather than overlap it. */
  let renewing = false;
  let pumping: Promise<void> | undefined;
  let pumpAgain = false;
  /** When a claim loop last got Redis's answer (monotonic). */
  let lastClaimLoopAt: number | undefined;
  /**
   * When a renewal last succeeded (monotonic), moved forward by the time
   * this process ran no delivery since: only time with a lease to renew
   * counts. A heartbeat that keeps failing leaves it behind, however
   * briefly a lost delivery is away before it is claimed again.
   */
  let lastRenewalAt: number | undefined;
  /** Since when no delivery runs; `undefined` while one does. */
  let idleSince: number | undefined;
  /** The last claim loop found no prefix this process can deliver. */
  let noTarget = false;
  let subscribed = false;
  let subscriptionFailures = 0;
  // A Redis outage fails every poll: one line, then one a minute.
  const logClaimFailure = createLogLimiter();
  const logRepairFailure = createLogLimiter();
  const logSubscribeFailure = createLogLimiter();
  const logHeartbeatFailure = createLogLimiter();
  const clock = monotonicNow;
  const visibilityMs = config.visibilityTimeoutMs;
  /** A strict consumer's deployment; `''` takes every deployment's messages. */
  const deployment =
    config.deploymentRouting === 'strict' ? (config.deploymentId ?? '') : '';
  const drainExpired = () => stopping || (closing && clock() >= drainBy);

  const run = async (script: LuaScript, args: ScriptArg[]) =>
    unwrapReply(
      script,
      await writeOnce(
        script.name,
        evalScript(redis, script, [], [prefix, ...args])
      )
    );

  /**
   * The prefixes a strict consumer delivers over HTTP: the SDK flow
   * route's own (`WORKFLOW_QUEUE_NAMESPACE`), and every prefix with a
   * registered route or handler. Another namespace of the same deployment
   * is another app's: its flow route would refuse the message and spend
   * its attempts.
   */
  function strictHttpPrefixes(): string[] {
    const prefixes = new Set<string>();
    try {
      prefixes.add(getQueueTopicPrefix('workflow', resolveQueueNamespace()));
    } catch {
      // An invalid namespace has no flow prefix; registered ones remain.
    }
    for (const p of targets.handlerPrefixes()) prefixes.add(p);
    for (const p of routePrefixes()) prefixes.add(p);
    return [...prefixes];
  }

  /**
   * The queue prefixes this process can deliver now; `'all'` with a
   * reachable app under shared routing.
   */
  async function deliverablePrefixes(): Promise<'all' | string[]> {
    const baseUrl = resolveBaseUrl();
    const reachable = baseUrl !== undefined && (await probe.check(baseUrl));
    if (reachable && deployment === '') return 'all';
    const prefixes = reachable
      ? strictHttpPrefixes()
      : targets.handlerPrefixes();
    if (!prefixes.length) return [];
    const start = firstPrefix % prefixes.length;
    firstPrefix = start;
    const count = Math.min(prefixes.length, PREFIX_LIMIT);
    return Array.from(
      { length: count },
      (_, i) => prefixes[(start + i) % prefixes.length]!
    );
  }

  // A legacy producer only updates the global index (and writes no
  // deployment). Advance through it independently of claims, even under
  // continuous arrivals. ZSCAN tolerates removals and equal scores. Its
  // COUNT is a hint, so slice before Lua.
  async function repair(): Promise<void> {
    repairing = true;
    let delay = REPAIR_INTERVAL_MS;
    try {
      const cursor = (await redis.get(keys.queueRepairCursor())) ?? '0';
      if (closing) return;
      const [next, pairs] = await redis.zscan(
        keys.queueDue(),
        cursor,
        'COUNT',
        CLAIM_SCAN_LIMIT
      );
      const size = 2 * CLAIM_SCAN_LIMIT;
      // Even an empty page can have a nonzero next cursor.
      for (let i = 0; !closing; i += size) {
        const last = i + size >= pairs.length;
        const changed = await run(QUEUE_REPAIR, [
          cursor,
          last ? next : '',
          ...pairs.slice(i, i + size),
        ]);
        // Strict HTTP targets can also serve registered routes and the SDK flow.
        if (changed.some((p) => deployment !== '' || targets.handler(text(p))))
          kick();
        if (last) break;
      }
      if (next !== '0') delay = REPAIR_PAGE_MS;
    } catch (error) {
      if (!closing) {
        logRepairFailure(() =>
          console.warn(
            '[better-world-redis] queue index repair failed',
            describeError(error)
          )
        );
      }
    } finally {
      repairing = false;
      scheduleRepair(delay);
    }
  }

  function scheduleRepair(delay: number): void {
    if (closing || !needsRepair || repairTimer || repairing) return;
    repairTimer = setTimeout(() => {
      repairTimer = undefined;
      if (needsRepair) void repair();
    }, delay);
    repairTimer.unref();
  }

  function setPollTimer(at: number): void {
    clearTimeout(pollTimer);
    pollAt = at;
    pollTimer = setTimeout(poll, Math.max(0, at - Date.now()));
    pollTimer.unref();
  }

  /**
   * The next poll: at the poll interval, or sooner when a message falls due
   * (`nextDueMs`, Redis clock, 5 ms late for clock skew). A process that
   * can take nothing (`idle`: no free slot or nothing deliverable) polls at
   * the interval only, to return lapsed leases: a finishing delivery kicks
   * a claim itself.
   */
  function schedulePoll(nextDueMs: number | undefined, idle: boolean): void {
    if (closing) return;
    let at = Date.now() + config.pollIntervalMs;
    if (!idle) {
      for (const due of [nextDueMs, wokenDueAt]) {
        if (due !== undefined) at = Math.min(at, due + 5);
      }
    }
    wokenDueAt = undefined;
    setPollTimer(at);
  }

  /** Whether this process can take a message now, as far as it knows without I/O. */
  function canTake(): boolean {
    if (config.workerConcurrency - inflight.size <= 0) return false;
    return (
      resolveBaseUrl() !== undefined || targets.handlerPrefixes().length > 0
    );
  }

  /**
   * A wake: `1` (or a due time already reached) claims now; a later due
   * time (a delayed message, Redis clock) moves the poll timer up to it.
   * A process that can take nothing ignores it.
   */
  function onWake(payload: string): void {
    if (closing || !canTake()) return;
    const dueAt = payload === '1' ? Number.NaN : Number(payload);
    if (!(dueAt > Date.now())) {
      kick();
      return;
    }
    advancePoll(dueAt);
  }

  function advancePoll(dueAt: number): void {
    if (pumping) {
      // The claim in progress may predate the message: schedulePoll
      // takes this due time into account when it ends.
      wokenDueAt = Math.min(wokenDueAt ?? dueAt, dueAt);
    } else if (dueAt + 5 < pollAt) {
      setPollTimer(dueAt + 5);
    }
  }

  function poll(): void {
    pollAt = Number.POSITIVE_INFINITY;
    kick();
  }

  function kick(): void {
    if (closing) return;
    if (pumping) {
      pumpAgain = true;
      return;
    }
    pumping = pump()
      .catch((error) => {
        // close() drops claims Redis has not answered.
        if (closing) return;
        diagnostics.count('queue.claim_loops', { result: 'failed' });
        logClaimFailure((failuresSinceLastLog) =>
          console.error('[better-world-redis] queue claim failed', {
            error: String(error),
            failuresSinceLastLog,
          })
        );
      })
      .finally(() => {
        pumping = undefined;
        if (pumpAgain) {
          pumpAgain = false;
          kick();
        }
      });
  }

  async function pump(): Promise<void> {
    let nextDue: number | undefined;
    let max = 0;
    try {
      for (let first = true; !closing; first = false) {
        const free = config.workerConcurrency - inflight.size;
        // Filled up by the previous round: a finishing delivery kicks the
        // next claim.
        if (!first && free <= 0) break;
        const deliverable = await deliverablePrefixes();
        if (closing) break;
        // Prefix and deployment indexes miss what legacy producers wrote.
        needsRepair =
          deliverable === 'all' ? deployment !== '' : deliverable.length > 0;
        if (needsRepair) {
          // Leave the startup command path clear for the first claims.
          scheduleRepair(100);
        }
        // Nothing this process can deliver: claim nothing (rule 21), but
        // still return lapsed leases to due.
        max = deliverable !== 'all' && deliverable.length === 0 ? 0 : free;
        // Redis sets each claimed lease's expiry no earlier than this.
        const claimedAt = clock();
        const reply = unwrapReply(
          QUEUE_CLAIM,
          await writeOnce(
            QUEUE_CLAIM.name,
            evalScriptBuffer(
              redis,
              QUEUE_CLAIM,
              [],
              [
                prefix,
                Math.max(0, max),
                config.visibilityTimeoutMs,
                CLAIM_SCAN_LIMIT,
                randomBytes(12).toString('hex'),
                `${deliverable === 'all' ? '1' : '0'}${deployment === '' ? '' : `:${deployment}`}`,
                ...(deliverable === 'all' ? [] : deliverable),
              ]
            )
          )
        );
        const due = text(reply[0]);
        nextDue = due === '' ? undefined : Number(due);
        const claimed = (reply.slice(1) as unknown[][]).map(parseClaimed);
        lastClaimLoopAt = clock();
        noTarget = deliverable !== 'all' && deliverable.length === 0;
        diagnostics.count('queue.claim_loops', {
          result: claimed.length > 0 ? 'claimed' : 'idle',
        });
        if (claimed.length > 0) {
          diagnostics.count('queue.claimed', undefined, claimed.length);
        }
        if (max > 0 && deliverable !== 'all') {
          // Give each busy prefix first choice in turn. Skip a whole empty
          // page when there are more registered prefixes than fit in Lua.
          firstPrefix += claimed.length ? 1 : deliverable.length;
        }
        if (closing) {
          // Claimed while closing: give it back at once, while it is ours.
          if (clock() < claimedAt + visibilityMs) {
            await Promise.all(
              claimed.map((message) =>
                // Unanswered, it lapses instead.
                run(QUEUE_RELEASE, [message.id, message.lease]).catch(() => {})
              )
            );
          }
          break;
        }
        for (const message of claimed) start(message, claimedAt);
        if (claimed.length === 0 || claimed.length < max) break;
      }
    } finally {
      // Idle: nothing deliverable, or every slot taken now.
      const idle = max <= 0 || config.workerConcurrency - inflight.size <= 0;
      schedulePoll(nextDue, idle);
    }
  }

  /** `lastRenewalAt` as of `now`, without the idle time up to it. */
  function renewedAt(now: number): number | undefined {
    if (lastRenewalAt === undefined || idleSince === undefined) {
      return lastRenewalAt;
    }
    return Math.min(now, lastRenewalAt + Math.max(0, now - idleSince));
  }

  function start(message: Claimed, claimedAt: number): void {
    if (idleSince !== undefined) {
      lastRenewalAt = renewedAt(claimedAt);
      idleSince = undefined;
    }
    const entry: InFlight = {
      message,
      controller: new AbortController(),
      deadline: claimedAt + visibilityMs,
      claimedAt,
      settling: false,
      done: Promise.resolve(),
    };
    inflight.set(message.lease, entry);
    armDeadline(entry);
    entry.done = deliver(entry)
      .catch((error) => {
        if (!entry.ended) {
          console.error('[better-world-redis] queue delivery failed', {
            queueName: message.queue,
            messageId: message.id,
            // This World's own errors name the script, never data. Others
            // only by name and code: a JSON parse error quotes the body.
            error:
              error instanceof WorkflowWorldError
                ? String(error)
                : describeError(error),
          });
        }
      })
      .finally(() => {
        clearTimeout(entry.timer);
        inflight.delete(message.lease);
        if (inflight.size === 0) idleSince = clock();
        diagnostics.time('queue.delivery_time', clock() - claimedAt);
        kick();
      });
  }

  /**
   * Whether this process may still act for `entry`'s lease. Past its
   * deadline it relinquishes the lease first, even when no timer could
   * fire (a stalled event loop).
   */
  function holds(entry: InFlight, now = clock()): boolean {
    if (entry.ended) return false;
    if (now < entry.deadline) return true;
    relinquish(entry, 'overdue');
    return false;
  }

  function armDeadline(entry: InFlight): void {
    clearTimeout(entry.timer);
    entry.timer = setTimeout(
      () => {
        // Node can fire before the fractional monotonic deadline.
        if (holds(entry)) armDeadline(entry);
      },
      Math.ceil(entry.deadline - clock())
    );
    entry.timer.unref();
  }

  /** Redis renewed the lease by a command sent at `sentAt`. */
  function extendLease(entry: InFlight, sentAt: number): void {
    // A delayed reply can resume before the overdue timer after a stall.
    if (!holds(entry) || sentAt + visibilityMs <= entry.deadline) return;
    entry.deadline = sentAt + visibilityMs;
    armDeadline(entry);
  }

  /**
   * Stops acting for `entry`'s lease: aborts its request (cancellation is
   * cooperative: a handler may run on), stops its renewals and suppresses
   * its outcome. A lost or overdue lease is left to lapse; its message is
   * delivered again, so work this delivery did may repeat.
   */
  function relinquish(entry: InFlight, why: Relinquished): void {
    if (entry.ended) return;
    entry.ended = why;
    clearTimeout(entry.timer);
    entry.controller.abort();
    if (why === 'cancelled') return;
    diagnostics.count('queue.lease_losses', { cause: why });
    console.warn(
      '[better-world-redis] queue delivery lost its lease: cancelled it and dropped its outcome; its message is delivered again',
      {
        queueName: entry.message.queue,
        messageId: entry.message.id,
        reason: why === 'lost' ? 'lease_lost' : 'lease_overdue',
      }
    );
  }

  /**
   * Gives a cancelled delivery's message back at once, keeping its delivery
   * count, if its lease is still this process's; else it lapses.
   */
  async function giveBack(entry: InFlight): Promise<void> {
    const owned = holds(entry);
    relinquish(entry, 'cancelled');
    if (!owned) return;
    await run(QUEUE_RELEASE, [entry.message.id, entry.message.lease]).catch(
      () => {}
    );
  }

  /**
   * Runs a settle script, fenced on `entry`'s lease in Redis. Once this
   * process relinquished the lease it sends nothing and returns `stale`.
   */
  async function settle(
    script: LuaScript,
    entry: InFlight,
    args: ScriptArg[]
  ): Promise<unknown[]> {
    if (!holds(entry)) return ['stale'];
    if (drainExpired()) {
      await giveBack(entry);
      return ['stale'];
    }
    entry.settling = true;
    try {
      const reply = await run(script, [
        entry.message.id,
        entry.message.lease,
        ...args,
      ]);
      if (text(reply[0]) === 'lost') relinquish(entry, 'lost');
      return reply;
    } finally {
      entry.settling = false;
    }
  }

  /** Requeues, and alerts when the target was paused. */
  async function requeue(
    entry: InFlight,
    delayMs: number,
    counter: '' | 'failures' | 'authRefusals' | 'connectFailures',
    options: {
      uncount?: boolean;
      hold?: '' | 'clear' | FailureReason;
      lastError?: FailureReason;
    } = {}
  ): Promise<void> {
    const reply = await settle(QUEUE_REQUEUE, entry, [
      Math.max(0, Math.round(delayMs)),
      counter,
      options.uncount ? '1' : '0',
      options.hold ?? '',
      options.lastError ?? '',
    ]);
    if (text(reply[0]) === 'requeued') {
      diagnostics.count('queue.retries', {
        reason: options.lastError ?? 'rescheduled',
      });
      alertHold(entry.message, text(reply[1]), options.hold);
    }
  }

  /**
   * Parks a message that exhausted a budget (`reason`), unless it is a
   * spec 9+ step message still inside its minimum redelivery span: then it
   * is retried after `fallbackDelayMs` (at least
   * {@link EXHAUSTED_STEP_RETRY_DELAY_MS}), as a requeue would. Every other
   * message, spec 9+ orchestration included, parks at its caps.
   */
  async function park(
    entry: InFlight,
    reason: ParkReason,
    lastError: FailureReason,
    fallbackDelayMs: number,
    counter: '' | 'failures' | 'authRefusals' | 'connectFailures',
    options: { uncount?: boolean; hold?: '' | 'clear' | FailureReason } = {}
  ): Promise<void> {
    const { message } = entry;
    const floored = message.singleOrchestrator && isStepMessage(message);
    const reply = await settle(QUEUE_PARK, entry, [
      reason,
      lastError,
      counter,
      options.uncount ? '1' : '0',
      options.hold ?? '',
      floored ? QUEUE_MIN_STEP_REDELIVERY_SPAN_MS : 0,
      Math.round(Math.max(fallbackDelayMs, EXHAUSTED_STEP_RETRY_DELAY_MS)),
    ]);
    if (text(reply[0]) === 'parked') {
      diagnostics.count('queue.parks', { reason });
      console.error(
        '[better-world-redis] queue message parked: fix its target, then redrive it',
        {
          queueName: message.queue,
          messageId: message.id,
          reason,
          lastError,
          generation: Number(text(reply[1])),
          parkedMessages: Number(text(reply[2])),
        }
      );
      alertHold(message, text(reply[3]), options.hold);
      return;
    }
    if (text(reply[0]) === 'requeued') {
      diagnostics.count('queue.retries', { reason: lastError });
      alertHold(message, text(reply[1]), options.hold);
    }
  }

  /** One limited alert per paused queue prefix. */
  const holdAlerts = new Map<string, ReturnType<typeof createLogLimiter>>();
  function alertHold(
    message: Claimed,
    until: string,
    hold: string | undefined
  ): void {
    if (until === '' || !hold || hold === 'clear') return;
    diagnostics.count('queue.target_pauses', { reason: hold });
    let log = holdAlerts.get(message.prefix);
    if (!log) {
      log = createLogLimiter();
      holdAlerts.set(message.prefix, log);
    }
    log((failuresSinceLastLog) =>
      console.error(
        '[better-world-redis] queue target paused: its deliveries keep failing; one probe follows the pause',
        {
          queuePrefix: message.prefix,
          reason: hold,
          pausedUntil: new Date(Number(until)).toISOString(),
          failuresSinceLastLog,
        }
      )
    );
  }

  async function send(
    message: Claimed,
    body: Buffer,
    key: string,
    signal: AbortSignal,
    handler: ReturnType<Targets['handler']>
  ): Promise<Response> {
    const headers: Record<string, string> = {
      ...message.headers,
      'content-type': 'application/json',
      [QUEUE_AUTH_HEADER]: key,
      [QUEUE_NAME_HEADER]: message.queue,
      [MESSAGE_ID_HEADER]: message.id,
      [ATTEMPT_HEADER]: String(
        Math.max(1, message.deliveries - message.handoffs)
      ),
      [DELIVERY_COUNT_HEADER]: String(message.deliveries + message.reruns),
      [CREATED_AT_HEADER]: new Date(message.createdAt).toISOString(),
      ...(message.gate !== '' && {
        [INVOCATION_STARTED_AT_HEADER]: String(message.holdStartedAt),
      }),
    };
    const route = targets.route(message.prefix);
    if (handler) {
      return handler(
        new Request(deliveryUrl(directBaseUrl(), route), {
          method: 'POST',
          headers,
          body: new Uint8Array(body),
          signal,
        })
      );
    }
    const baseUrl = resolveBaseUrl();
    if (baseUrl === undefined) throw noBaseUrlError();
    return transport.post(deliveryUrl(baseUrl, route), headers, body, signal);
  }

  /** Sends one delivery and classifies how it ended. */
  async function attempt(entry: InFlight, key: string): Promise<AttemptResult> {
    const { message } = entry;
    const cancel = entry.controller.signal;
    // Registrations can change while this request is in flight.
    const handler = targets.handler(message.prefix);
    const mode = targets.responseMode(message.prefix);
    const deadline =
      config.deliveryTimeoutMs > 0
        ? AbortSignal.timeout(config.deliveryTimeoutMs)
        : undefined;
    const signal = deadline ? AbortSignal.any([cancel, deadline]) : cancel;
    // The opt-in deadline is a counted failure, draining or not.
    const cutOff = (): AttemptResult =>
      cancel.aborted
        ? { kind: 'cancelled' }
        : { kind: 'uncertain', reason: 'deadline' };
    let response: Response;
    try {
      response = await untilAborted(
        send(message, deliveryBody(message, deployment), key, signal, handler),
        signal
      );
    } catch (error) {
      if (signal.aborted) return cutOff();
      // A registered handler's own downstream request may have failed
      // after the handler already performed work.
      if (!handler && neverConnected(error))
        return { kind: 'unreachable', error };
      return { kind: 'uncertain', reason: 'transport', error };
    }
    if (isQueueAuthRefusal(response)) {
      discardBody(response);
      return { kind: 'auth-refused' };
    }
    if (!response.ok) {
      // Never read into logs: an error body can echo the payload.
      discardBody(response);
      return { kind: 'http', status: response.status };
    }
    let answerText: string;
    try {
      answerText = await untilAborted(readAnswerText(response), signal);
    } catch (error) {
      if (error instanceof OversizedAnswerError) {
        return {
          kind: 'answer',
          answer:
            mode === 'lenient'
              ? { kind: 'ack' }
              : { kind: 'invalid', reason: 'oversized' },
        };
      }
      if (signal.aborted) return cutOff();
      return { kind: 'uncertain', reason: 'interrupted', error };
    }
    return {
      kind: 'answer',
      answer: parseHandlerAnswer(answerText, () => isInvocation(message), mode),
    };
  }

  async function deliver(entry: InFlight): Promise<void> {
    const { message } = entry;
    let keyRotations = 0;
    for (;;) {
      if (!holds(entry)) return;
      const key = await authKey.current();
      if (!holds(entry)) return;
      if (drainExpired()) {
        // A coalesced re-run would start past close()'s drain deadline.
        await giveBack(entry);
        return;
      }
      const answerBy = config.deliveryTimeoutMs
        ? clock() + config.deliveryTimeoutMs
        : Number.POSITIVE_INFINITY;
      let result = await attempt(entry, key);
      // Whoever cancelled it settles it: close() gave it back, or the
      // lease is gone.
      if (result.kind === 'cancelled' || !holds(entry)) return;
      // Promise continuations may run before timers after a synchronous
      // handler blocks the event loop.
      if (drainExpired()) {
        await giveBack(entry);
        return;
      }
      if (clock() >= answerBy)
        result = { kind: 'uncertain', reason: 'deadline' };

      switch (result.kind) {
        case 'answer': {
          const { answer } = result;
          if (answer.kind === 'ack') {
            const sentAt = clock();
            const reply = await settle(QUEUE_ACK, entry, [
              message.rerun ? '1' : '0',
              MAX_COALESCED_RERUNS,
              config.visibilityTimeoutMs,
            ]);
            if (text(reply[0]) !== 'rerun') return;
            diagnostics.count('queue.reruns');
            // A re-run keeps the lease, renewed by the same script.
            extendLease(entry, sentAt);
            // Wakes were coalesced into this delivery: run the handler again
            // with the same message, attempt and invocation start (rule 19).
            message.reruns = Number(text(reply[1]));
            message.consumed = true;
            message.rerunResume = text(reply[2]);
            continue;
          }
          if (answer.kind === 'invalid') {
            // A 2xx that is not the protocol (HTML from another server on
            // the port, a proxy page, a truncated body): it proves nothing.
            console.warn(
              '[better-world-redis] queue delivery got an invalid answer; its effect is uncertain, retrying',
              {
                queueName: message.queue,
                messageId: message.id,
                reason: 'malformed_response',
                detail: answer.reason,
              }
            );
            await retryOrPark(
              entry,
              retryDelayMs(message.failures + 1),
              'failures',
              'malformed_response',
              'malformed_response'
            );
            return;
          }
          if (
            answer.kind === 'timeout' &&
            answer.seconds === 0 &&
            message.singleOrchestrator &&
            message.handoffs < MAX_HANDOFFS
          ) {
            const reply = await settle(QUEUE_HANDOFF, entry, []);
            if (text(reply[0]) === 'handoff')
              diagnostics.count('queue.handoffs');
            return;
          }
          const seconds =
            answer.kind === 'timeout'
              ? Math.max(0, answer.seconds)
              : NON_FINITE_TIMEOUT_SECONDS;
          await retryOrPark(entry, seconds * 1000, '', 'rescheduled', 'clear');
          return;
        }
        case 'http':
          console.warn(
            `[better-world-redis] queue message failed (HTTP ${result.status}), retrying`,
            { queueName: message.queue, messageId: message.id }
          );
          // An answer other than a refusal: whatever paused the target
          // (refusals, invalid answers) no longer holds.
          await retryOrPark(
            entry,
            retryDelayMs(message.failures + 1),
            'failures',
            'http_error',
            'clear'
          );
          return;
        case 'uncertain':
          console.warn(
            '[better-world-redis] queue delivery ended without an answer; its effect is uncertain, retrying',
            {
              queueName: message.queue,
              messageId: message.id,
              reason: result.reason,
              ...(result.error !== undefined && {
                error: describeError(result.error),
              }),
            }
          );
          await retryOrPark(
            entry,
            retryDelayMs(message.failures + 1),
            'failures',
            result.reason,
            ''
          );
          return;
        case 'unreachable': {
          probe.forget();
          const failures = message.connectFailures - message.connectBase + 1;
          console.warn(
            '[better-world-redis] queue delivery could not reach its target, retrying',
            {
              queueName: message.queue,
              messageId: message.id,
              error: describeError(result.error),
            }
          );
          const delayMs = retryDelayMs(failures);
          if (failures < MAX_PRECONNECT_FAILURES) {
            await requeue(entry, delayMs, 'connectFailures', {
              uncount: true,
              lastError: 'unreachable',
            });
          } else {
            await park(
              entry,
              'unreachable',
              'unreachable',
              delayMs,
              'connectFailures',
              { uncount: true }
            );
          }
          return;
        }
        case 'auth-refused': {
          // The runtime's own refusal: the route holds another key. A
          // refused delivery touched no run, so it is not counted.
          const reloaded = await authKey.reload();
          if (reloaded !== key && keyRotations < MAX_UNCOUNTED_KEY_ROTATIONS) {
            keyRotations++;
            continue;
          }
          // Refused with the key Redis holds: does the app use the same
          // Redis and WORKFLOW_REDIS_KEY_PREFIX? Pause the target (shared,
          // expiring, one probe at its end) and keep the message.
          const refusals = message.authRefusals - message.refusalBase + 1;
          const delayMs = retryDelayMs(refusals);
          if (refusals < MAX_QUEUE_AUTH_REFUSALS) {
            await requeue(entry, delayMs, 'authRefusals', {
              uncount: true,
              hold: 'auth_refused',
              lastError: 'auth_refused',
            });
            return;
          }
          await park(
            entry,
            'auth_refused',
            'auth_refused',
            delayMs,
            'authRefusals',
            { uncount: true, hold: 'auth_refused' }
          );
          return;
        }
      }
    }
  }

  /**
   * A counted redelivery after `delayMs`; parked once the message's
   * attempts since it was enqueued or redriven reach the limit.
   */
  async function retryOrPark(
    entry: InFlight,
    delayMs: number,
    counter: '' | 'failures',
    lastError: FailureReason,
    hold: '' | 'clear' | FailureReason
  ): Promise<void> {
    const { message } = entry;
    const attempts =
      message.deliveries - message.handoffs - message.attemptBase;
    if (attempts >= MAX_DELIVERY_ATTEMPTS) {
      await park(entry, 'attempts_exhausted', lastError, delayMs, counter, {
        hold,
      });
      return;
    }
    await requeue(entry, delayMs, counter, { hold, lastError });
  }

  /**
   * Renews every lease this process still holds, in one script. A reply
   * naming a lease relinquishes that claim only; any other lease in the
   * batch is renewed from the dispatch time. One renewal at a time, and a
   * reply later than the visibility timeout is not awaited: every lease in
   * its batch would be past its deadline by then.
   */
  async function heartbeat(): Promise<void> {
    if (renewing || drainExpired()) return;
    const now = clock();
    const batch = [...inflight.values()].filter((entry) => holds(entry, now));
    if (batch.length === 0) return;
    renewing = true;
    try {
      const sentAt = clock();
      const renewal = run(QUEUE_EXTEND, [
        visibilityMs,
        ...batch.flatMap((entry) => [entry.message.id, entry.message.lease]),
      ]);
      if (!(await settlesBy(renewal, sentAt + visibilityMs))) {
        throw new Error(
          `queue lease renewal got no reply within ${visibilityMs} ms`
        );
      }
      const lost = new Set((await renewal).map(text));
      lastRenewalAt = Math.max(lastRenewalAt ?? sentAt, sentAt);
      for (const entry of batch) {
        // Settled meanwhile: its lease is gone with it.
        if (inflight.get(entry.message.lease) !== entry) continue;
        if (lost.has(entry.message.lease)) relinquish(entry, 'lost');
        else extendLease(entry, sentAt);
      }
    } finally {
      renewing = false;
    }
  }

  async function subscribe(backoff = 100): Promise<void> {
    try {
      const stop = await ctx.signals.subscribe(keys.wakeQueueChannel(), onWake);
      if (closing) return stop();
      unsubscribe = stop;
      subscribed = true;
      // Cover the gap between the first claim and SUBSCRIBE becoming live.
      if (canTake()) advancePoll(Date.now() + 50);
    } catch (error) {
      if (closing) return;
      subscriptionFailures++;
      diagnostics.count('queue.subscription_failures');
      logSubscribeFailure(() =>
        console.warn(
          '[better-world-redis] queue subscription failed, polling',
          describeError(error)
        )
      );
      subscriptionTimer = setTimeout(
        () => void subscribe(Math.min(10_000, backoff * 2)),
        backoff * (0.5 + Math.random() / 2)
      );
      subscriptionTimer.unref();
    }
  }

  return {
    async start() {
      if (closing || started) return;
      started = true;
      lastRenewalAt = clock();
      idleSince = lastRenewalAt;
      heartbeatTimer = setInterval(
        () => {
          heartbeat().catch((error) => {
            if (stopping) return;
            diagnostics.count('queue.renewal_failures');
            logHeartbeatFailure((failuresSinceLastLog) =>
              console.error('[better-world-redis] queue heartbeat failed', {
                error: String(error),
                failuresSinceLastLog,
              })
            );
          });
        },
        Math.max(1, Math.floor(config.visibilityTimeoutMs / 3))
      );
      heartbeatTimer.unref();
      kick();
      void subscribe();
      redis
        .zcard(keys.queueParked())
        .then((parked) => {
          if (parked > 0 && !closing) {
            console.warn(
              `[better-world-redis] ${parked} parked queue message(s) wait for an operator: list them with listParkedMessages() and redrive them once their targets are fixed`
            );
          }
        })
        .catch(() => {});
    },
    targetsChanged() {
      if (started) kick();
    },
    close(cleanupBy) {
      closed ??= (async () => {
        drainBy = clock() + config.drainTimeoutMs;
        const by = cleanupBy ?? drainBy + visibilityMs;
        closing = true;
        clearTimeout(pollTimer);
        clearTimeout(subscriptionTimer);
        clearTimeout(repairTimer);
        unsubscribe?.();
        // Drain: claim nothing more (a claim in progress gives back what it
        // took), keep renewing, and let active deliveries settle.
        await settlesBy(
          Promise.all([
            pumping,
            ...[...inflight.values()].map((entry) => entry.done),
          ]),
          drainBy
        );
        // Past the drain deadline: cancel what still runs and give its
        // message back, keeping its delivery count; the next delivery, here
        // or in another process, is counted above this one. A settle in
        // flight finishes instead. Redis gets what remains of one
        // visibility timeout; a lease it never answers for lapses.
        stopping = true;
        clearInterval(heartbeatTimer);
        const cut = [...inflight.values()].filter(
          (entry) => !entry.ended && !entry.settling
        ).length;
        if (cut > 0) diagnostics.count('queue.drain_timeouts', undefined, cut);
        const remaining = [...inflight.values()].map((entry) =>
          entry.settling
            ? entry.done
            : Promise.all([giveBack(entry), entry.done])
        );
        await settlesBy(Promise.all([pumping, ...remaining]), by);
        transport.close();
      })();
      return closed;
    },
    state() {
      const lastRenewalAt = renewedAt(clock());
      let oldestClaimedAt: number | undefined;
      for (const entry of inflight.values()) {
        oldestClaimedAt = Math.min(
          oldestClaimedAt ?? entry.claimedAt,
          entry.claimedAt
        );
      }
      return {
        started,
        polled: lastClaimLoopAt !== undefined,
        activeDeliveries: inflight.size,
        ...(lastClaimLoopAt !== undefined && { lastClaimLoopAt }),
        ...(lastRenewalAt !== undefined && { lastRenewalAt }),
        ...(oldestClaimedAt !== undefined && { oldestClaimedAt }),
        subscribed: subscribed && ctx.signals.connected?.() !== false,
        subscriptionFailures,
        noTarget,
      };
    },
  };
}
