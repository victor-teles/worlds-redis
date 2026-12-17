import {
  MessageId,
  parseQueueRoute,
  type Queue,
  QueuePrefix,
  ValidQueueName,
} from '@workflow/world';
import { z } from 'zod';
import { decodeBody } from './delivery.js';

/**
 * When the current hold of a run's gate began (epoch ms), sent to the
 * handler as `invocationStartedAt`: the same for every coalesced re-run of
 * a delivery, so a late re-run does not get a fresh inline budget.
 */
export const INVOCATION_STARTED_AT_HEADER =
  'x-workflow-redis-invocation-started-at';

/** Delivery headers, as world-local and world-postgres name them. */
export const QUEUE_NAME_HEADER = 'x-vqs-queue-name';
export const MESSAGE_ID_HEADER = 'x-vqs-message-id';
export const ATTEMPT_HEADER = 'x-vqs-message-attempt';
export const DELIVERY_COUNT_HEADER = 'x-vqs-message-delivery-count';
export const CREATED_AT_HEADER = 'x-vqs-message-created-at';

const HeaderParser = z.object({
  [QUEUE_NAME_HEADER]: ValidQueueName,
  [MESSAGE_ID_HEADER]: MessageId,
  [ATTEMPT_HEADER]: z.coerce.number().int().positive(),
  [DELIVERY_COUNT_HEADER]: z.coerce.number().int().positive().optional(),
  [CREATED_AT_HEADER]: z.iso.datetime().optional(),
  [INVOCATION_STARTED_AT_HEADER]: z.coerce.number().int().positive().optional(),
});

/**
 * What a handler's 2xx answer asks the queue to do. The answer is this
 * World's own protocol between `createQueueHandler` and its delivery loop:
 *
 * - `{ ok: true }`: acknowledge a message that is not an invocation.
 * - `{ result }` (`{}` when the result is `undefined`, as `Response.json`
 *   writes it): acknowledge an `invoke` request. Never queue control.
 * - `{ timeoutSeconds: n }` with a finite `n`, not on an invocation.
 * - `{ timeoutSeconds: null }`: the handler returned a non-finite
 *   `timeoutSeconds` (`Response.json` would turn `Infinity` into `null`
 *   anyway). Never a handoff (rule 17): a counted redelivery after
 *   {@link NON_FINITE_TIMEOUT_SECONDS}.
 *
 * Anything else (HTML, an empty or truncated body, contradictory fields) is
 * `invalid`: the request did not reach a handler that speaks the protocol,
 * so it proves nothing and the message is retried. A target registered
 * with `responses: 'lenient'` acknowledges those instead.
 */
export type HandlerAnswer =
  | { kind: 'ack' }
  | { kind: 'timeout'; seconds: number }
  | { kind: 'non-finite' }
  | { kind: 'invalid'; reason: InvalidAnswerReason };

/** Why a 2xx answer is not a valid protocol answer. Stable codes. */
export type InvalidAnswerReason =
  | 'empty'
  | 'not_json'
  | 'not_object'
  | 'unrecognized'
  | 'contradictory'
  | 'oversized';

/** How strictly a delivery target's 2xx answers are read. */
export type ResponseMode = 'strict' | 'lenient';

/** Options for {@link Targets.registerHandler} and {@link Targets.registerRoute}. */
export interface QueueTargetOptions {
  /**
   * `'strict'` (the default): a 2xx answer must be one of the protocol's
   * answers, or the delivery is retried as failed. `'lenient'`: a 2xx body
   * this World does not recognize acknowledges, for a target that answers
   * with its own bodies on purpose. The SDK's flow route is always strict.
   */
  responses?: ResponseMode;
}

/**
 * The delay of a redelivery a handler asked for with a non-finite
 * `timeoutSeconds`: world-vercel's longest redelivery delay.
 */
export const NON_FINITE_TIMEOUT_SECONDS = 900;

/**
 * Reads a 2xx answer's body. `invocation()` says whether the delivered
 * message is an `invoke` request; it is called only for an answer that
 * depends on it.
 */
export function parseHandlerAnswer(
  text: string,
  invocation: () => boolean,
  mode: ResponseMode = 'strict'
): HandlerAnswer {
  const answer = readAnswer(text, invocation);
  if (answer.kind === 'invalid' && mode === 'lenient') return { kind: 'ack' };
  return answer;
}

function readAnswer(text: string, invocation: () => boolean): HandlerAnswer {
  if (text.trim() === '') return { kind: 'invalid', reason: 'empty' };
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { kind: 'invalid', reason: 'not_json' };
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return { kind: 'invalid', reason: 'not_object' };
  }
  const fields = Object.keys(parsed);
  const answer = parsed as Record<string, unknown>;
  if (invocation()) {
    // `{ result }`, or `{}` for an undefined result.
    if (fields.length === 0 || (fields.length === 1 && 'result' in answer)) {
      return { kind: 'ack' };
    }
    return { kind: 'invalid', reason: 'unrecognized' };
  }
  if (fields.length > 1) return { kind: 'invalid', reason: 'contradictory' };
  if (fields[0] === 'ok' && answer.ok === true) return { kind: 'ack' };
  if (fields[0] === 'timeoutSeconds') {
    const seconds = answer.timeoutSeconds;
    if (seconds === null) return { kind: 'non-finite' };
    if (
      typeof seconds === 'number' &&
      Number.isFinite(seconds) &&
      Number.isSafeInteger(Date.now() + Math.round(Math.max(0, seconds) * 1000))
    ) {
      return { kind: 'timeout', seconds };
    }
  }
  return { kind: 'invalid', reason: 'unrecognized' };
}

type RouteHandler = (req: Request) => Promise<Response>;

/**
 * `createQueueHandler(prefix, handler)`: the route the app serves for a
 * queue prefix. Refuses a queue name outside the prefix (400), passes the
 * delivery's `meta`, maps the result per rule 17, and answers 500 when the
 * handler throws. Authentication is the runtime's: its flow route checks
 * `QUEUE_AUTH_HEADER` before it calls this.
 */
export const createQueueHandler: Queue['createQueueHandler'] = (
  prefix,
  handler
): RouteHandler => {
  return async (req) => {
    const headers = HeaderParser.safeParse(Object.fromEntries(req.headers));
    if (!headers.success || !req.body) {
      return Response.json(
        {
          error: req.body ? 'Missing required headers' : 'Missing request body',
        },
        { status: 400 }
      );
    }
    const queueName = headers.data[QUEUE_NAME_HEADER];
    if (!queueName.startsWith(prefix)) {
      return Response.json(
        {
          error: 'Unhandled queue',
          detail: `This route handles queue prefix "${prefix}", not "${queueName}".`,
        },
        { status: 400 }
      );
    }
    const attempt = headers.data[ATTEMPT_HEADER];
    const createdAt = headers.data[CREATED_AT_HEADER];
    const invocationStartedAt = headers.data[INVOCATION_STARTED_AT_HEADER];
    try {
      const body = decodeBody(new Uint8Array(await req.arrayBuffer()));
      const result = await handler(body, {
        attempt,
        deliveryCount: headers.data[DELIVERY_COUNT_HEADER] ?? attempt,
        ...(createdAt !== undefined && { createdAt: new Date(createdAt) }),
        ...(invocationStartedAt !== undefined && { invocationStartedAt }),
        queueName,
        messageId: headers.data[MESSAGE_ID_HEADER],
      });
      if (
        typeof body === 'object' &&
        body !== null &&
        (body as { invoke?: unknown }).invoke === true
      ) {
        return Response.json({ result });
      }
      const timeoutSeconds = (result as { timeoutSeconds?: unknown } | null)
        ?.timeoutSeconds;
      if (typeof timeoutSeconds === 'number') {
        // Explicit, not left to `Response.json`: a non-finite value is sent
        // as `null`, which the delivery loop never reads as a handoff.
        return Response.json({
          timeoutSeconds: Number.isFinite(timeoutSeconds)
            ? timeoutSeconds
            : null,
        });
      }
      return Response.json({ ok: true });
    } catch (error) {
      return Response.json(String(error), { status: 500 });
    }
  };
};

function responseMode(options: QueueTargetOptions | undefined): ResponseMode {
  const mode = options?.responses ?? 'strict';
  if (mode !== 'strict' && mode !== 'lenient') {
    throw new Error(
      `Invalid responses option ${JSON.stringify(mode)}: use 'strict' or 'lenient'`
    );
  }
  return mode;
}

/**
 * Where each queue prefix's messages go: an in-process handler
 * (`registerHandler`), else an app route (`registerRoute`), else the
 * Workflow SDK's flow route. Read at each delivery attempt, with how
 * strictly the chosen target's answers are read.
 */
export function createTargets() {
  const handlers = new Map<
    string,
    { handler: RouteHandler; mode: ResponseMode }
  >();
  const routes = new Map<string, { path: string; mode: ResponseMode }>();
  return {
    registerHandler(
      prefix: QueuePrefix,
      handler: RouteHandler,
      options?: QueueTargetOptions
    ): void {
      const mode = responseMode(options);
      handlers.set(QueuePrefix.parse(prefix), { handler, mode });
    },
    registerRoute(
      prefix: QueuePrefix,
      path: string,
      options?: QueueTargetOptions
    ): void {
      const mode = responseMode(options);
      routes.set(QueuePrefix.parse(prefix), {
        path: parseQueueRoute(path),
        mode,
      });
    },
    handler(prefix: string): RouteHandler | undefined {
      return handlers.get(prefix)?.handler;
    },
    route(prefix: string): string | undefined {
      return routes.get(prefix)?.path;
    },
    /** How the prefix's current target's answers are read. */
    responseMode(prefix: string): ResponseMode {
      return handlers.get(prefix)?.mode ?? routes.get(prefix)?.mode ?? 'strict';
    },
    /** Prefixes with an in-process handler. */
    handlerPrefixes(): string[] {
      return [...handlers.keys()];
    },
  };
}

export type Targets = ReturnType<typeof createTargets>;
