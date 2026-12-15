import { QueuePrefix } from '@workflow/world';
import type { WorldContext } from '../context.js';
import { NO_DIAGNOSTICS } from '../diagnostics.js';
import {
  PARKED_FIELDS,
  QUEUE_PARKED_LIST,
  QUEUE_REDRIVE,
} from '../lua/queue.js';
import { evalScript, unwrapReply, writeOnce } from '../redis.js';

/**
 * Why a message was parked. Stable codes, for alerts:
 *
 * - `attempts_exhausted`: `MAX_DELIVERY_ATTEMPTS` counted deliveries since
 *   it was enqueued or last redriven (see `lastError` for the last one).
 * - `auth_refused`: the target refused it as unauthenticated
 *   `MAX_QUEUE_AUTH_REFUSALS` times with an unchanged key.
 * - `unreachable`: `MAX_PRECONNECT_FAILURES` deliveries never reached the
 *   target.
 *
 * A spec 9+ step message (`stepId`) is parked for any of these only once
 * `QUEUE_MIN_STEP_REDELIVERY_SPAN_MS` passed since its first delivery (or
 * its last redrive). Until then exhausted steps retry at least a minute
 * apart under the usual counting rules. Every other message parks at the cap.
 */
export type ParkReason = 'attempts_exhausted' | 'auth_refused' | 'unreachable';

/**
 * How a delivery failed. Stable codes. `transport`, `interrupted`,
 * `deadline` and `malformed_response` leave the delivery's effect
 * uncertain: the handler may have run.
 */
export type FailureReason =
  | 'http_error'
  | 'malformed_response'
  | 'transport'
  | 'interrupted'
  | 'deadline'
  | 'rescheduled'
  | 'auth_refused'
  | 'unreachable';

/**
 * A parked message's metadata. Never its body, headers or idempotency key:
 * look the run up by `runId` to verify what the message's last deliveries
 * did before redriving it.
 */
export interface ParkedMessage {
  messageId: string;
  queueName: string;
  queuePrefix: string;
  /**
   * The run the message belongs to (an orchestrator or a step message, of
   * any spec version); absent for a message without a run.
   */
  runId?: string;
  createdAt: Date;
  /** The first delivery since enqueue or the last redrive. */
  firstDeliveredAt?: Date;
  parkedAt: Date;
  reason: ParkReason;
  lastError?: FailureReason;
  /** Pass it to {@link ParkedMessages.redrive}: it names this parking. */
  generation: number;
  /** Counted deliveries (`attempt`), over the message's whole life. */
  attempts: number;
  /** Every delivery, handoffs included. */
  deliveries: number;
  failures: number;
  authRefusals: number;
  connectFailures: number;
  redrives: number;
}

export interface ListParkedOptions {
  /** `nextCursor` of the previous page; omit for the first page. */
  cursor?: string;
  /** Message ids scanned for this page, 1 to 1000 (default 100). */
  limit?: number;
  /** Only messages of this queue prefix. */
  queuePrefix?: string;
}

export interface ParkedPage {
  messages: ParkedMessage[];
  /** Absent on the last page. A page may hold fewer messages than `limit`. */
  nextCursor?: string;
  /** Parked messages in this World's key prefix, all queue prefixes. */
  total: number;
}

/**
 * - `redriven`: this request made the parking due again.
 * - `already-redriven`: an earlier request for this generation did.
 * - `stale`: the message is not parked under this generation (parked again
 *   since, or never parked).
 * - `ineligible`: the message's run reached a terminal status (completed,
 *   failed, cancelled), or no longer exists and the message is not the
 *   run's start (a start may precede its run).
 * - `conflict`: another message holds its idempotency key.
 * - `not-found`: no such message.
 */
export type RedriveStatus =
  | 'redriven'
  | 'already-redriven'
  | 'stale'
  | 'ineligible'
  | 'conflict'
  | 'not-found';

export interface RedriveRequest {
  messageId: string;
  generation: number;
}

/**
 * Operator access to parked messages: for trusted code inside the app
 * (a script, an admin job behind the app's own authorization), never for
 * request input.
 */
export interface ParkedMessages {
  list(options?: ListParkedOptions): Promise<ParkedPage>;
  redrive(request: RedriveRequest): Promise<{ status: RedriveStatus }>;
}

const DEFAULT_LIMIT = 100;
const MAX_LIMIT = 1000;
const MESSAGE_ID = /^msg_[0-9A-Za-z]{1,64}$/;

function text(value: unknown): string {
  return value === null || value === undefined ? '' : String(value);
}

function date(value: string): Date | undefined {
  return value === '' ? undefined : new Date(Number(value));
}

function count(value: string): number {
  return Number(value || '0');
}

function parseRow(row: unknown[]): ParkedMessage {
  const f = Object.fromEntries(
    PARKED_FIELDS.map((name, i) => [name, text(row[i + 1])])
  ) as Record<(typeof PARKED_FIELDS)[number], string>;
  // Rows parked before `runId` was recorded name a gated message's run only.
  const runId =
    f.runId !== ''
      ? f.runId
      : f.gate !== '' && f.gate.startsWith(f.prefix)
        ? f.gate.slice(f.prefix.length)
        : undefined;
  const firstDeliveredAt = date(f.windowAt);
  return {
    messageId: text(row[0]),
    queueName: f.queue,
    queuePrefix: f.prefix,
    ...(runId !== undefined && { runId }),
    createdAt: new Date(count(f.createdAt)),
    ...(firstDeliveredAt !== undefined && { firstDeliveredAt }),
    parkedAt: new Date(count(f.parkedAt)),
    reason: f.parkedReason as ParkReason,
    ...(f.lastError !== '' && { lastError: f.lastError as FailureReason }),
    generation: count(f.parkedGen),
    attempts: count(f.deliveries) - count(f.handoffs),
    deliveries: count(f.deliveries),
    failures: count(f.failures),
    authRefusals: count(f.authRefusals),
    connectFailures: count(f.connectFailures),
    redrives: count(f.redrives),
  };
}

export function createParkedMessages(ctx: WorldContext): ParkedMessages {
  const prefix = ctx.keys.prefix;
  return {
    async list(options = {}) {
      const limit = options.limit ?? DEFAULT_LIMIT;
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
        throw new TypeError(`limit must be an integer from 1 to ${MAX_LIMIT}`);
      }
      const cursor = options.cursor ?? '';
      if (cursor !== '' && !MESSAGE_ID.test(cursor)) {
        throw new TypeError('Invalid parked message cursor');
      }
      const only =
        options.queuePrefix === undefined
          ? ''
          : QueuePrefix.parse(options.queuePrefix);
      const reply = unwrapReply(
        QUEUE_PARKED_LIST,
        await evalScript(
          ctx.redis,
          QUEUE_PARKED_LIST,
          [],
          [prefix, cursor, limit, only]
        )
      );
      const next = text(reply[1]);
      return {
        total: Number(reply[0]),
        messages: (reply.slice(2) as unknown[][]).map(parseRow),
        ...(next !== '' && { nextCursor: next }),
      };
    },

    async redrive(request) {
      const { messageId, generation } = request;
      if (typeof messageId !== 'string' || !MESSAGE_ID.test(messageId)) {
        throw new TypeError('Invalid queue message id');
      }
      if (!Number.isSafeInteger(generation) || generation < 1) {
        throw new TypeError('generation must be a positive integer');
      }
      // Repeating a generation cannot enqueue twice. After acknowledgement
      // deletes the message there is no receipt and a repeat gets not-found.
      const reply = unwrapReply(
        QUEUE_REDRIVE,
        await writeOnce(
          QUEUE_REDRIVE.name,
          evalScript(
            ctx.redis,
            QUEUE_REDRIVE,
            [],
            [prefix, messageId, generation]
          )
        )
      );
      const status = text(reply[0]) as RedriveStatus;
      (ctx.diagnostics ?? NO_DIAGNOSTICS).count('queue.redrives', { status });
      return { status };
    },
  };
}
