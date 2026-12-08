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
 * What a handler's answer asks the queue to do. The answer is this World's
 * own protocol between `createQueueHandler` and its delivery loop:
 *
 * - `{ ok: true }` or `{ result }` (an `invoke` request): acknowledge.
 * - `{ timeoutSeconds: n }` with a finite `n`.
 * - `{ timeoutSeconds: null }`: the handler returned a non-finite
 *   `timeoutSeconds` (`Response.json` would turn `Infinity` into `null`
 *   anyway). Never a handoff (rule 17): a counted redelivery after
 *   {@link NON_FINITE_TIMEOUT_SECONDS}.
 */
export type HandlerAnswer =
  | { kind: 'ack' }
  | { kind: 'timeout'; seconds: number }
  | { kind: 'non-finite' };

/**
 * The delay of a redelivery a handler asked for with a non-finite
 * `timeoutSeconds`: world-vercel's longest redelivery delay.
 */
export const NON_FINITE_TIMEOUT_SECONDS = 900;

/** Reads a 2xx answer's body. Anything unrecognized acknowledges. */
export function parseHandlerAnswer(text: string): HandlerAnswer {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { kind: 'ack' };
  }
  if (
    typeof parsed !== 'object' ||
    parsed === null ||
    !('timeoutSeconds' in parsed) ||
    'result' in parsed
  ) {
    return { kind: 'ack' };
  }
  const seconds = (parsed as { timeoutSeconds: unknown }).timeoutSeconds;
  if (typeof seconds === 'number' && Number.isFinite(seconds)) {
    return { kind: 'timeout', seconds };
  }
  return { kind: 'non-finite' };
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

/**
 * Where each queue prefix's messages go: an in-process handler
 * (`registerHandler`), else an app route (`registerRoute`), else the
 * Workflow SDK's flow route. Read at each delivery attempt.
 */
export function createTargets() {
  const handlers = new Map<string, RouteHandler>();
  const routes = new Map<string, string>();
  return {
    registerHandler(prefix: QueuePrefix, handler: RouteHandler): void {
      handlers.set(QueuePrefix.parse(prefix), handler);
    },
    registerRoute(prefix: QueuePrefix, path: string): void {
      routes.set(QueuePrefix.parse(prefix), parseQueueRoute(path));
    },
    handler(prefix: string): RouteHandler | undefined {
      return handlers.get(prefix);
    },
    route(prefix: string): string | undefined {
      return routes.get(prefix);
    },
    /** Prefixes with an in-process handler. */
    handlerPrefixes(): string[] {
      return [...handlers.keys()];
    },
  };
}

export type Targets = ReturnType<typeof createTargets>;
