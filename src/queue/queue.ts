import { QUEUE_AUTH_HEADER } from '@workflow/utils';
import {
  isSingleOrchestratorMessage,
  MessageId,
  parseQueueName,
  type Queue,
  singleOrchestratorRunIdOf,
} from '@workflow/world';
import { monotonicFactory } from 'ulid';
import type { WorldContext } from '../context.js';
import { QUEUE_ENQUEUE } from '../lua/queue.js';
import { evalScript, unwrapReply } from '../redis.js';
import { createQueueAuthKey, encodeBody } from './delivery.js';
import {
  createQueueHandler,
  createTargets,
  INVOCATION_STARTED_AT_HEADER,
} from './handler.js';
import { createWorker } from './worker.js';

export type RedisQueue = Queue &
  Required<
    Pick<Queue, 'registerHandler' | 'registerRoute' | 'createQueueHandler'>
  > & {
    /** Starts this process's consumers (idempotent). */
    start(): Promise<void>;
    close(): Promise<void>;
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

/** The durable queue: messages, delivery leases and per-run gates in Redis. */
export function createQueue(ctx: WorldContext): RedisQueue {
  const targets = createTargets();
  const authKey = createQueueAuthKey(ctx);
  const worker = createWorker(ctx, targets, authKey);
  let closed = false;

  /**
   * Starts this process's consumers unless it never consumes. Called by
   * `start()` and, lazily, by `queue()` (rule 21): nothing calls an
   * external World's `start()`, so whichever process enqueues consumes.
   */
  const startConsumers = (): Promise<void> => {
    if (closed || ctx.config.skipWorkers) return Promise.resolve();
    return worker.start();
  };

  const queue: Queue['queue'] = async (queueName, message, opts) => {
    const { prefix } = parseQueueName(queueName);
    const fields = message as Record<string, unknown>;
    const runId = singleOrchestratorRunIdOf(message);
    // Keyed by prefix as well, so a run never gates another prefix's messages.
    const gate = runId === undefined ? '' : `${prefix}${runId}`;
    const delayMs =
      opts?.delaySeconds && opts.delaySeconds > 0
        ? Math.round(opts.delaySeconds * 1000)
        : 0;
    const reply = unwrapReply(
      QUEUE_ENQUEUE,
      await evalScript(
        ctx.redis,
        QUEUE_ENQUEUE,
        [],
        [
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
        ]
      )
    );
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
    registerHandler: targets.registerHandler,
    registerRoute: targets.registerRoute,
    async start() {
      // Creates the app's key if no process has yet, so this process's
      // route accepts deliveries from memory from the first one on.
      await authKey.current();
      await startConsumers();
    },
    async close() {
      closed = true;
      await worker.close();
      authKey.close();
    },
  };
}
