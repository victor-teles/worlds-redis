import { QUEUE_AUTH_HEADER } from '@workflow/utils';
import {
  isSingleOrchestratorMessage,
  MessageId,
  orchestratorRunIdOf,
  parseQueueName,
  type Queue,
  type QueueOptions,
  type QueuePrefix,
  singleOrchestratorRunIdOf,
  type ValidQueueName,
} from '@workflow/world';
import { monotonicFactory } from 'ulid';
import { decodeOptional } from '../codec.js';
import { DEFAULT_DEPLOYMENT_ID, isStrictDeploymentId } from '../config.js';
import type { WorldContext } from '../context.js';
import type { ConsumerState } from '../diagnostics.js';
import { badRequest } from '../errors.js';
import { QUEUE_ENQUEUE } from '../lua/queue.js';
import { writeWithReceipt } from '../operations.js';
import { recordedQueuePrefix } from '../storage/event-request.js';
import { createQueueAuthKey, encodeBody } from './delivery.js';
import {
  createQueueHandler,
  createTargets,
  INVOCATION_STARTED_AT_HEADER,
  type QueueTargetOptions,
} from './handler.js';
import {
  createParkedMessages,
  type ListParkedOptions,
  type ParkedPage,
  type RedriveRequest,
  type RedriveStatus,
} from './parked.js';
import { createWorker } from './worker.js';

export type RedisQueue = Omit<Queue, 'registerHandler' | 'registerRoute'> &
  Required<Pick<Queue, 'createQueueHandler'>> & {
    /**
     * `Queue.registerHandler`. `options.responses: 'lenient'` acknowledges
     * 2xx answers this World does not recognize, for a handler that answers
     * with its own bodies on purpose.
     */
    registerHandler(
      prefix: QueuePrefix,
      handler: (req: Request) => Promise<Response>,
      options?: QueueTargetOptions
    ): void;
    /** `Queue.registerRoute`, with the same `options` as `registerHandler`. */
    registerRoute(
      prefix: QueuePrefix,
      path: string,
      options?: QueueTargetOptions
    ): void;
    /**
     * One page of parked messages: metadata only, never bodies or headers.
     * Trusted operator access (see the README's "Parked messages").
     */
    listParkedMessages(options?: ListParkedOptions): Promise<ParkedPage>;
    /**
     * Makes one parking of a message due again, once: repeat it freely
     * with the same `generation`. Trusted operator access.
     */
    redriveParkedMessage(
      request: RedriveRequest
    ): Promise<{ status: RedriveStatus }>;
    /** Starts this process's consumers (idempotent). */
    start(): Promise<void>;
    /**
     * Stops consuming: drains active deliveries for `drainTimeoutMs`, then
     * gives back the rest, returning by `cleanupBy` (monotonic clock).
     * Idempotent.
     */
    close(cleanupBy?: number): Promise<void>;
  };

/**
 * Whether a gated message may be coalesced into its run's running delivery
 * (rule 19): acknowledged, and covered by that delivery's re-run, which
 * reads the run's log. A start message (`runInput`), a legacy resume
 * (`hookInput`) and an invocation (`invoke`) carry data the log does not
 * hold, so they wait for the gate and are delivered with their own
 * `messageId`. So do a `run.wakeUp()` message (`completeWaits`), whose wait
 * names would be lost, and a recovery message (`recovery`), as world-local
 * does: waiting is always correct, coalescing only saves a delivery.
 */
function isCoalescible(message: Record<string, unknown>): boolean {
  return !(
    'runInput' in message ||
    'hookInput' in message ||
    message.invoke === true ||
    (Array.isArray(message.completeWaits) &&
      message.completeWaits.length > 0) ||
    message.recovery === true
  );
}

/** A hook wake's resume timing, handed to the delivery it is coalesced into. */
function wakeResumeOf(message: Record<string, unknown>): string {
  if (message.hookResumeTiming === undefined) return '';
  return JSON.stringify({
    hookResumeTiming: message.hookResumeTiming,
    ...(message.traceCarrier !== undefined && {
      traceCarrier: message.traceCarrier,
    }),
    ...(message.wakeEventId !== undefined && {
      wakeEventId: message.wakeEventId,
    }),
  });
}

/** Headers the queue sets itself; a caller's copy is dropped. */
const RESERVED_HEADERS = new Set([
  QUEUE_AUTH_HEADER,
  INVOCATION_STARTED_AT_HEADER,
  'content-type',
]);

function callerHeaders(headers: Record<string, string> | undefined): string {
  const kept = Object.entries(headers ?? {}).filter(([name]) => {
    const lower = name.toLowerCase();
    return !RESERVED_HEADERS.has(lower) && !lower.startsWith('x-vqs-');
  });
  return kept.length === 0 ? '' : JSON.stringify(Object.fromEntries(kept));
}

const generateId = monotonicFactory();

/** `deploymentId` of an object field, when the message carries one. */
function nestedDeployment(value: unknown): unknown {
  return typeof value === 'object' && value !== null
    ? (value as { deploymentId?: unknown }).deploymentId
    : undefined;
}

/**
 * The deployment a send names: `opts.deploymentId`, and the ids the SDK's
 * messages carry (`runInput` on a start, `runContext` on a step,
 * `hookInput` on a legacy resume). `''` when none: the queue then routes a
 * run's message by its stored run alone, never by the sender. Strict
 * routing refuses, before anything is written, an id that names no build
 * or two that disagree; shared routing keeps the first as metadata.
 */
function deploymentHint(
  ctx: WorldContext,
  fields: Record<string, unknown>,
  opts: QueueOptions | undefined
): string {
  const strict = ctx.config.deploymentRouting === 'strict';
  const named = [
    nestedDeployment(fields.runInput),
    nestedDeployment(fields.runContext),
    nestedDeployment(fields.hookInput),
    opts?.deploymentId,
  ].filter((id) => id !== undefined);
  const ids = new Set<string>();
  for (const id of named) {
    if (typeof id !== 'string' || (strict && !isStrictDeploymentId(id))) {
      if (!strict) continue;
      throw badRequest(
        `Queue message names deployment ${JSON.stringify(id)}, which strict routing cannot pin: name one build`,
        'deployment-invalid'
      );
    }
    ids.add(id);
  }
  if (strict && ids.size > 1) {
    throw badRequest(
      `Queue message names more than one deployment (${[...ids].map((id) => JSON.stringify(id)).join(', ')})`,
      'deployment-conflict'
    );
  }
  return ids.values().next().value ?? '';
}

/**
 * Writes one message (`QUEUE_ENQUEUE`). `recoverGraceMs` makes it a
 * recovery wake, written only while its run's recorded work is uncovered
 * (see the script). Resolves with the script's reply.
 */
export async function enqueueMessage(
  ctx: WorldContext,
  queueName: ValidQueueName,
  message: unknown,
  opts?: QueueOptions,
  recoverGraceMs?: number
): Promise<unknown[]> {
  const { prefix } = parseQueueName(queueName);
  const fields = message as Record<string, unknown>;
  const hint = deploymentHint(ctx, fields, opts);
  const runId = singleOrchestratorRunIdOf(message);
  // Keyed by prefix as well, so a run never gates another prefix's messages.
  const gate = runId === undefined ? '' : `${prefix}${runId}`;
  // Every message of a run, steps included: a redrive checks the run.
  const ownerRunId =
    fields.__healthCheck !== true && typeof fields.runId === 'string'
      ? fields.runId
      : '';
  // Only an orchestrator wake reads the run's log, so only it covers the
  // run's recorded work: never a step message, a health check naming a run,
  // a long wait's intermediate hop or an invocation, which carry a run id too.
  const covers =
    ownerRunId !== '' &&
    orchestratorRunIdOf(message) === ownerRunId &&
    fields.invoke !== true;
  const delayMs =
    opts?.delaySeconds && opts.delaySeconds > 0
      ? Math.round(opts.delaySeconds * 1000)
      : 0;
  const args = [
    ctx.keys.prefix,
    `msg_${generateId()}`,
    queueName,
    prefix,
    encodeBody(message),
    opts?.idempotencyKey ?? '',
    callerHeaders(opts?.headers),
    gate,
    isSingleOrchestratorMessage(message) ? '1' : '0',
    gate !== '' && isCoalescible(fields) ? '1' : '0',
    gate !== '' && fields.invoke !== true ? '1' : '0',
    gate === '' ? '' : wakeResumeOf(fields),
    delayMs,
    ownerRunId,
    ownerRunId !== '' && 'runInput' in fields ? '1' : '0',
    hint,
    ctx.config.deploymentId ?? DEFAULT_DEPLOYMENT_ID,
    ctx.config.deploymentRouting === 'strict' ? '1' : '0',
    covers ? '1' : '0',
    recoverGraceMs === undefined ? '' : recoverGraceMs,
  ];
  const result = await writeWithReceipt(ctx.redis, QUEUE_ENQUEUE, args);
  if (String(result[2]) !== 'needs-prefix') return result;

  // Older runs stored the namespace only in the immutable CBOR context.
  // The first call queued nothing. Decode in Node and retry once, with
  // Lua rechecking all current ownership and generation information.
  const context = await ctx.redis.hgetBuffer(
    ctx.keys.run(ownerRunId),
    'executionContext'
  );
  const legacyPrefix = recordedQueuePrefix(decodeOptional(context)) ?? '';
  return writeWithReceipt(ctx.redis, QUEUE_ENQUEUE, [...args, legacyPrefix]);
}

export interface QueueHooks {
  /** Called once this process's consumers have started. */
  consumersStarted?(): void;
}

/** The durable queue: messages, delivery leases and per-run gates in Redis. */
export function createQueue(
  ctx: WorldContext,
  hooks: QueueHooks = {}
): RedisQueue & {
  /** This process's consumer, once started; for `health()`. */
  consumerState(): ConsumerState | undefined;
} {
  const targets = createTargets();
  const authKey = createQueueAuthKey(ctx);
  const routePrefixes = new Set<string>();
  const worker = createWorker(ctx, targets, authKey, () => [...routePrefixes]);
  const parked = createParkedMessages(ctx);
  let closed = false;
  let closing: Promise<void> | undefined;
  let starting: Promise<void> | undefined;

  /**
   * Starts this process's consumers unless it never consumes. Called by
   * `start()` and, lazily, by `queue()` (rule 21): nothing calls an
   * external World's `start()`, so whichever process enqueues consumes.
   */
  const startConsumers = (): Promise<void> => {
    if (closed || ctx.config.skipWorkers) return Promise.resolve();
    starting ??= authKey
      .current()
      .then(() => worker.start())
      .then(() => {
        if (!closed) hooks.consumersStarted?.();
      })
      .catch((error) => {
        starting = undefined;
        throw error;
      });
    return starting;
  };

  const queue: Queue['queue'] = async (queueName, message, opts) => {
    const reply = await enqueueMessage(ctx, queueName, message, opts);
    // A process without a delivery target defers consuming; it never fails
    // the send for it.
    startConsumers().catch((error) => {
      console.error(
        '[better-world-redis] failed to start the queue consumer',
        error
      );
    });
    return { messageId: MessageId.parse(String(reply[0])) };
  };

  return {
    async getDeploymentId() {
      return ctx.config.deploymentId ?? 'redis';
    },
    // Every delivery carries the app's key from Redis, and the runtime
    // refuses one that does not (D3).
    queueAuthMode: 'loopback',
    queue,
    createQueueHandler,
    registerHandler(prefix, handler, options) {
      targets.registerHandler(prefix, handler, options);
      worker.targetsChanged();
    },
    registerRoute(prefix, path, options) {
      targets.registerRoute(prefix, path, options);
      // A strict consumer claims a routed prefix over HTTP.
      routePrefixes.add(prefix);
      worker.targetsChanged();
    },
    listParkedMessages: parked.list,
    redriveParkedMessage: parked.redrive,
    consumerState() {
      const state = worker.state();
      return state.started ? state : undefined;
    },
    async start() {
      // Creates the app's key if no process has yet, so this process's
      // route accepts deliveries from memory from the first one on.
      if (closed) return;
      if (ctx.config.skipWorkers) await authKey.current();
      else await startConsumers();
    },
    close(cleanupBy) {
      closed = true;
      closing ??= worker.close(cleanupBy).finally(() => authKey.close());
      return closing;
    },
  };
}
