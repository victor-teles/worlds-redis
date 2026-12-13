import { randomBytes } from 'node:crypto';
import {
  createLogLimiter,
  isQueueAuthRefusal,
  QUEUE_AUTH_HEADER,
} from '@workflow/utils';
import type { WorldContext } from '../context.js';
import {
  CLAIMED_FIELDS,
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_HANDOFF,
  QUEUE_RELEASE,
  QUEUE_REQUEUE,
} from '../lua/queue.js';
import {
  evalScript,
  evalScriptBuffer,
  type LuaScript,
  type ScriptArg,
  unwrapReply,
  writeOnce,
} from '../redis.js';
import {
  createHttpTransport,
  createLoopbackProbe,
  deliveryUrl,
  directBaseUrl,
  type QueueAuthKey,
  resolveBaseUrl,
} from './delivery.js';
import {
  ATTEMPT_HEADER,
  CREATED_AT_HEADER,
  DELIVERY_COUNT_HEADER,
  INVOCATION_STARTED_AT_HEADER,
  MESSAGE_ID_HEADER,
  NON_FINITE_TIMEOUT_SECONDS,
  parseHandlerAnswer,
  QUEUE_NAME_HEADER,
  type Targets,
} from './handler.js';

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
 * The most counted deliveries (`attempt`) of one message before it is
 * given up: a guard against a message that fails forever. The runtime's
 * own delivery cap is far below it.
 */
export const MAX_DELIVERY_ATTEMPTS = 256;

/** Auth refusals of one message, with an unchanged key, before it is given up. */
export const MAX_QUEUE_AUTH_REFUSALS = 5;

/** Refusals retried at once because the key in Redis changed. */
export const MAX_UNCOUNTED_KEY_ROTATIONS = 16;

const LINEAR_RETRY_DELIVERIES = 32;
const LINEAR_RETRY_DELAY_MS = 5_000;
const MAX_RETRY_DELAY_MS = 60_000;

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
function deliveryBody(message: Claimed): Buffer {
  if (!message.consumed) return message.body;
  const {
    hookResumeTiming: _consumed,
    wakeEventId: _consumedWake,
    ...rest
  } = JSON.parse(message.body.toString('utf8')) as Record<string, unknown>;
  const resume = message.rerunResume
    ? (JSON.parse(message.rerunResume) as Record<string, unknown>)
    : {};
  return Buffer.from(JSON.stringify({ ...rest, ...resume }));
}

/** A transport error that proves the request never reached the app. */
function neverConnected(error: unknown): boolean {
  let current = error;
  for (let depth = 0; current && depth < 5; depth++) {
    const code = (current as { code?: unknown }).code;
    if (code === 'ECONNREFUSED') return true;
    current = (current as { cause?: unknown }).cause;
  }
  return false;
}

interface InFlight {
  message: Claimed;
  controller: AbortController;
}

export interface Worker {
  /** Subscribes to wakes and starts claiming. Idempotent. */
  start(): Promise<void>;
  close(): Promise<void>;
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
  authKey: QueueAuthKey
): Worker {
  const { config, keys, redis } = ctx;
  const prefix = keys.prefix;
  const transport = createHttpTransport();
  const probe = createLoopbackProbe();
  const inflight = new Map<string, InFlight>();

  let started: Promise<void> | undefined;
  let closing = false;
  let closed: Promise<void> | undefined;
  let unsubscribe: (() => void) | undefined;
  let pollTimer: NodeJS.Timeout | undefined;
  /** When `pollTimer` fires, by this process's clock. */
  let pollAt = Number.POSITIVE_INFINITY;
  /** The earliest due time a delayed wake announced during a claim. */
  let wokenDueAt: number | undefined;
  let heartbeatTimer: NodeJS.Timeout | undefined;
  let pumping: Promise<void> | undefined;
  let pumpAgain = false;
  // A Redis outage fails every poll: one line, then one a minute.
  const logClaimFailure = createLogLimiter();

  const run = async (script: LuaScript, args: ScriptArg[]) =>
    unwrapReply(
      script,
      await writeOnce(
        script.name,
        evalScript(redis, script, [], [prefix, ...args])
      )
    );

  /** The queue prefixes this process can deliver now; `'all'` with a reachable app. */
  async function deliverablePrefixes(): Promise<'all' | string[]> {
    const baseUrl = resolveBaseUrl();
    if (baseUrl !== undefined && (await probe.check(baseUrl))) return 'all';
    return targets.handlerPrefixes();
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
        // Nothing this process can deliver: claim nothing (rule 21), but
        // still return lapsed leases to due.
        max = deliverable !== 'all' && deliverable.length === 0 ? 0 : free;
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
                deliverable === 'all' ? '1' : '0',
                ...(deliverable === 'all' ? [] : deliverable),
              ]
            )
          )
        );
        const due = text(reply[0]);
        nextDue = due === '' ? undefined : Number(due);
        const claimed = (reply.slice(1) as unknown[][]).map(parseClaimed);
        for (const message of claimed) {
          if (closing) {
            // Claimed while closing: give it back at once.
            await settle(QUEUE_RELEASE, message, []);
            continue;
          }
          start(message);
        }
        if (claimed.length === 0 || claimed.length < max) break;
      }
    } finally {
      // Idle: nothing deliverable, or every slot taken now.
      const idle = max <= 0 || config.workerConcurrency - inflight.size <= 0;
      schedulePoll(nextDue, idle);
    }
  }

  function start(message: Claimed): void {
    const controller = new AbortController();
    inflight.set(message.lease, { message, controller });
    deliver(message, controller.signal)
      .catch((error) => {
        if (!closing) {
          console.error('[better-world-redis] queue delivery failed', {
            queueName: message.queue,
            messageId: message.id,
            error: String(error),
          });
        }
      })
      .finally(() => {
        inflight.delete(message.lease);
        kick();
      });
  }

  /** Runs a settle script, fenced on `message`'s lease. */
  async function settle(
    script: LuaScript,
    message: Claimed,
    args: ScriptArg[]
  ): Promise<unknown[]> {
    return run(script, [message.id, message.lease, ...args]);
  }

  async function requeue(
    message: Claimed,
    delayMs: number,
    counter: '' | 'failures' | 'authRefusals',
    uncount = false
  ): Promise<void> {
    await settle(QUEUE_REQUEUE, message, [
      Math.max(0, Math.round(delayMs)),
      counter,
      uncount ? '1' : '0',
    ]);
  }

  /** Gives a message up: deleted, its gate released. */
  async function drop(message: Claimed, reason: string): Promise<void> {
    console.error(`[better-world-redis] ${reason}; giving the message up`, {
      queueName: message.queue,
      messageId: message.id,
    });
    await settle(QUEUE_ACK, message, ['0', MAX_COALESCED_RERUNS, 0]);
  }

  async function send(
    message: Claimed,
    body: Buffer,
    key: string,
    signal: AbortSignal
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
    const handler = targets.handler(message.prefix);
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
    if (baseUrl === undefined) {
      throw new Error('Unable to resolve base URL for workflow queue.');
    }
    return transport.post(deliveryUrl(baseUrl, route), headers, body, signal);
  }

  async function deliver(message: Claimed, signal: AbortSignal): Promise<void> {
    let keyRotations = 0;
    for (;;) {
      const key = await authKey.current();
      let response: Response;
      let answerText: string;
      try {
        response = await send(message, deliveryBody(message), key, signal);
        answerText = await response.text();
      } catch (error) {
        // close() released the message already.
        if (closing || signal.aborted) return;
        const uncount = neverConnected(error);
        if (uncount) probe.forget();
        console.warn(
          '[better-world-redis] queue delivery failed at the transport, retrying',
          {
            queueName: message.queue,
            messageId: message.id,
            error: String(error),
          }
        );
        await requeue(
          message,
          retryDelayMs(message.failures + 1),
          'failures',
          uncount
        );
        return;
      }
      if (closing) return;

      if (!response.ok) {
        if (isQueueAuthRefusal(response)) {
          // The runtime's own refusal: the route holds another key. A
          // refused delivery touched no run, so it is not counted.
          const reloaded = await authKey.reload();
          if (reloaded !== key && keyRotations < MAX_UNCOUNTED_KEY_ROTATIONS) {
            keyRotations++;
            continue;
          }
          if (message.authRefusals + 1 >= MAX_QUEUE_AUTH_REFUSALS) {
            await drop(
              message,
              `queue delivery refused as unauthenticated ${MAX_QUEUE_AUTH_REFUSALS} times (does the app use the same Redis and WORKFLOW_REDIS_KEY_PREFIX?)`
            );
            return;
          }
          await requeue(
            message,
            retryDelayMs(message.authRefusals + 1),
            'authRefusals',
            true
          );
          return;
        }
        console.warn(
          `[better-world-redis] queue message failed (HTTP ${response.status}), retrying`,
          {
            queueName: message.queue,
            messageId: message.id,
            handlerError: answerText.slice(0, 2_000),
          }
        );
        await retryOrDrop(message, retryDelayMs(message.failures + 1), true);
        return;
      }

      const answer = parseHandlerAnswer(answerText);
      if (answer.kind === 'ack') {
        const reply = await settle(QUEUE_ACK, message, [
          message.rerun ? '1' : '0',
          MAX_COALESCED_RERUNS,
          config.visibilityTimeoutMs,
        ]);
        if (text(reply[0]) !== 'rerun') return;
        // Wakes were coalesced into this delivery: run the handler again
        // with the same message, attempt and invocation start (rule 19).
        message.reruns = Number(text(reply[1]));
        message.consumed = true;
        message.rerunResume = text(reply[2]);
        continue;
      }
      if (
        answer.kind === 'timeout' &&
        answer.seconds === 0 &&
        message.singleOrchestrator &&
        message.handoffs < MAX_HANDOFFS
      ) {
        await settle(QUEUE_HANDOFF, message, []);
        return;
      }
      const seconds =
        answer.kind === 'timeout'
          ? Math.max(0, answer.seconds)
          : NON_FINITE_TIMEOUT_SECONDS;
      await retryOrDrop(message, seconds * 1000, false);
      return;
    }
  }

  /** A counted redelivery after `delayMs`, unless the message is out of attempts. */
  async function retryOrDrop(
    message: Claimed,
    delayMs: number,
    failed: boolean
  ): Promise<void> {
    if (message.deliveries - message.handoffs >= MAX_DELIVERY_ATTEMPTS) {
      await drop(
        message,
        `queue message exhausted its safety limit (${MAX_DELIVERY_ATTEMPTS} attempts)`
      );
      return;
    }
    await requeue(message, delayMs, failed ? 'failures' : '');
  }

  async function heartbeat(): Promise<void> {
    if (closing || inflight.size === 0) return;
    const pairs = [...inflight.values()].flatMap((entry) => [
      entry.message.id,
      entry.message.lease,
    ]);
    // A lost lease needs nothing here: its settle script refuses it.
    await run(QUEUE_EXTEND, [config.visibilityTimeoutMs, ...pairs]);
  }

  return {
    start() {
      if (closing) return Promise.resolve();
      started ??= (async () => {
        unsubscribe = await ctx.signals.subscribe(
          keys.wakeQueueChannel(),
          onWake
        );
        if (closing) {
          unsubscribe();
          return;
        }
        heartbeatTimer = setInterval(
          () => {
            heartbeat().catch((error) => {
              if (!closing) {
                console.error(
                  '[better-world-redis] queue heartbeat failed',
                  error
                );
              }
            });
          },
          Math.max(1, Math.floor(config.visibilityTimeoutMs / 3))
        );
        heartbeatTimer.unref();
        kick();
      })();
      return started;
    },
    close() {
      closed ??= (async () => {
        closing = true;
        clearTimeout(pollTimer);
        clearInterval(heartbeatTimer);
        await started?.catch(() => {});
        unsubscribe?.();
        // A claim in progress registers what it took before we release.
        await pumping;
        const entries = [...inflight.values()];
        for (const entry of entries) entry.controller.abort();
        // Back to due at once, keeping their delivery count: the next
        // delivery, here or in another process, is counted above this one.
        await Promise.all(
          entries.map((entry) =>
            settle(QUEUE_RELEASE, entry.message, []).catch(() => {})
          )
        );
        transport.close();
      })();
      return closed;
    },
  };
}
