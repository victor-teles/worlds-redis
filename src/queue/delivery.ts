import { connect } from 'node:net';
import {
  createAppRouteUrl,
  createWorkflowBaseUrl,
  createWorkflowUrl,
  generateQueueAuthKey,
  globalSingleton,
  setQueueAuthKeySource,
} from '@workflow/utils';
import {
  createNodeHttpAgents,
  destroyNodeHttpAgents,
  nodeHttpFetch,
} from '@workflow/world/node-http.js';
import type { WorldContext } from '../context.js';

/**
 * Message bodies travel as JSON, with `Uint8Array` values in the tagged
 * envelope world-local and world-postgres use (`{ __type: 'Uint8Array',
 * data: '<base64>' }`): `runInput.input` is bytes on a start message.
 */
export function encodeBody(value: unknown): Buffer {
  return Buffer.from(
    JSON.stringify(value, (_key, v) =>
      v instanceof Uint8Array
        ? { __type: 'Uint8Array', data: Buffer.from(v).toString('base64') }
        : v
    )
  );
}

export function decodeBody(bytes: Uint8Array | string): unknown {
  const text =
    typeof bytes === 'string' ? bytes : Buffer.from(bytes).toString('utf8');
  return JSON.parse(text, (_key, v) =>
    v !== null &&
    typeof v === 'object' &&
    v.__type === 'Uint8Array' &&
    typeof v.data === 'string'
      ? new Uint8Array(Buffer.from(v.data, 'base64'))
      : v
  );
}

/**
 * The app's base URL for HTTP delivery, read at each attempt as the
 * first-party Worlds read it: `WORKFLOW_LOCAL_BASE_URL`, else
 * `http://localhost:$PORT`. `undefined` when neither is set.
 */
export function resolveBaseUrl(): string | undefined {
  const configured = process.env.WORKFLOW_LOCAL_BASE_URL;
  if (configured) return configured;
  const port = process.env.PORT;
  if (port) return createWorkflowBaseUrl(`http://localhost:${port}`);
  return undefined;
}

/** The URL an in-process delivery's `Request` carries. */
export function directBaseUrl(): string {
  return (
    process.env.WORKFLOW_LOCAL_BASE_URL ||
    createWorkflowBaseUrl('http://localhost')
  );
}

/** A prefix's registered route on `baseUrl`, else the flow route. */
export function deliveryUrl(baseUrl: string, route: string | undefined) {
  return route
    ? createAppRouteUrl(baseUrl, route)
    : createWorkflowUrl(baseUrl, { type: 'flow' });
}

function loopbackHosts(hostname: string): string[] {
  if (hostname === 'localhost') return ['127.0.0.1', '::1'];
  if (hostname === '[::1]') return ['::1'];
  return hostname === '127.0.0.1' || hostname === '::1' ? [hostname] : [];
}

function canConnect(host: string, port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = connect({ host, port });
    socket.unref();
    const finish = (reachable: boolean) => {
      socket.destroy();
      resolve(reachable);
    };
    socket.setTimeout(200, () => finish(false));
    socket.once('connect', () => finish(true));
    socket.once('error', () => finish(false));
  });
}

/**
 * Whether a base URL can take deliveries now. A loopback target (the app
 * on this machine) is probed over TCP until it accepts a connection, as
 * the Postgres World does before it consumes, so a process whose app is
 * not listening yet (a CLI, a starting dev server) claims nothing. Another
 * host is assumed reachable. Remembered per URL until `forget()`.
 */
export function createLoopbackProbe() {
  const reachable = new Set<string>();
  return {
    async check(baseUrl: string): Promise<boolean> {
      if (reachable.has(baseUrl)) return true;
      let url: URL;
      try {
        url = new URL(baseUrl);
      } catch {
        return false;
      }
      const hosts = loopbackHosts(url.hostname);
      const port = Number(url.port || (url.protocol === 'https:' ? 443 : 80));
      let ok = hosts.length === 0;
      for (const host of hosts) {
        if (ok) break;
        ok = await canConnect(host, port);
      }
      if (ok) reachable.add(baseUrl);
      return ok;
    },
    forget(): void {
      reachable.clear();
    },
  };
}

/**
 * HTTP delivery over Node's core HTTP client, with no deadline: a delivery
 * runs inline steps before it responds (rule 16), and undici's `fetch`
 * cannot lift its 300 s default without a dispatcher of its own.
 */
export function createHttpTransport() {
  const agents = createNodeHttpAgents({
    maxSockets: Number.POSITIVE_INFINITY,
    keepAliveMs: 30_000,
  });
  return {
    post(
      url: string,
      headers: Record<string, string>,
      body: Uint8Array,
      signal: AbortSignal
    ): Promise<Response> {
      return nodeHttpFetch(url, {
        method: 'POST',
        headers: new Headers(headers),
        body,
        signal,
        agents,
      });
    },
    close(): void {
      destroyNodeHttpAgents(agents);
    },
  };
}

/** How often the receiving side may reread the key from Redis. */
const KEY_RELOAD_INTERVAL_MS = 250;

/** This World's view of the app's queue auth key (D3). */
export interface QueueAuthKey {
  /** The key to send, read from Redis on first use. */
  current(): Promise<string>;
  /** Rereads the key from Redis after a refusal, and returns it. */
  reload(): Promise<string>;
  /** Unregisters the receiving-side key source. */
  close(): void;
}

/**
 * The app's queue key lives in Redis (`P:queue-auth-key`), created once
 * with `SET NX` by whichever process needs it first and never rotated, so
 * every process on the same Redis and prefix sends and accepts the same
 * key. It is never stored with a message.
 *
 * Creating the World registers a receiving-side key source with
 * `@workflow/utils`, which the runtime's flow route checks deliveries
 * against: `current()` returns the key held in memory (no I/O) and
 * `reload()` reads Redis, at most every 250 ms.
 */
export function createQueueAuthKey(ctx: WorldContext): QueueAuthKey {
  let key: string | undefined;
  let loading: Promise<string> | undefined;
  let lastReloadAt = Number.NEGATIVE_INFINITY;

  const load = (): Promise<string> => {
    loading ??= (async () => {
      const generated = generateQueueAuthKey();
      const existing = (await ctx.redis.call(
        'SET',
        ctx.keys.queueAuthKey(),
        generated,
        'NX',
        'GET'
      )) as string | null;
      key = existing ?? generated;
      return key;
    })().finally(() => {
      loading = undefined;
    });
    return loading;
  };

  // One source per World instance: two Worlds on different prefixes in one
  // process each accept their own key.
  const counter = globalSingleton(
    'better-world-redis//queueAuthKeySourceCounter',
    1,
    () => ({ next: 0 })
  );
  const sourceId = `better-world-redis:${ctx.keys.prefix}#${++counter.next}`;
  setQueueAuthKeySource(sourceId, {
    current: () => key,
    reload: async () => {
      const now = Date.now();
      if (key !== undefined && now - lastReloadAt < KEY_RELOAD_INTERVAL_MS) {
        return key;
      }
      lastReloadAt = now;
      try {
        return await load();
      } catch {
        return key;
      }
    },
  });

  return {
    async current() {
      return key ?? load();
    },
    reload: load,
    close() {
      setQueueAuthKeySource(sourceId, undefined);
    },
  };
}

/** The most bytes of a 2xx answer read; a longer one is invalid. */
export const MAX_ANSWER_BYTES = 1024 * 1024;

/** Thrown when an answer is longer than {@link MAX_ANSWER_BYTES}. */
export class OversizedAnswerError extends Error {
  constructor() {
    super(`Queue handler answer exceeds ${MAX_ANSWER_BYTES} bytes`);
    this.name = 'OversizedAnswerError';
  }
}

/** Reads at most `limit` bytes of a response body as UTF-8. */
export async function readAnswerText(
  response: Response,
  limit = MAX_ANSWER_BYTES
): Promise<string> {
  const reader = response.body?.getReader();
  if (!reader) return '';
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) {
      void reader.cancel().catch(() => {});
      throw new OversizedAnswerError();
    }
    chunks.push(value);
  }
  return Buffer.concat(chunks).toString('utf8');
}

/** A custom stream may never finish cancelling. Do not hold a worker slot. */
export function discardBody(response: Response): void {
  void response.body?.cancel().catch(() => {});
}

/** Error codes that prove a request never left this process. */
const PRE_CONNECT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ERR_WORKFLOW_REDIS_NO_BASE_URL',
]);

/** The first error code along `error`'s cause chain, if any. */
export function errorCode(error: unknown): string | undefined {
  let current = error;
  for (let depth = 0; current && depth < 5; depth++) {
    const code = (current as { code?: unknown }).code;
    if (typeof code === 'string') return code;
    current = (current as { cause?: unknown }).cause;
  }
  return undefined;
}

/** A transport error that proves the request never reached the app. */
export function neverConnected(error: unknown): boolean {
  let current = error;
  for (let depth = 0; current && depth < 5; depth++) {
    const code = (current as { code?: unknown }).code;
    if (typeof code === 'string' && PRE_CONNECT_CODES.has(code)) return true;
    current = (current as { cause?: unknown }).cause;
  }
  return false;
}

/**
 * What a log may say about a delivery error: its name and code, never its
 * message, which can carry a URL with credentials or a response excerpt.
 */
export function describeError(error: unknown): { name: string; code?: string } {
  const name =
    error instanceof Error
      ? error.name
      : typeof error === 'object'
        ? 'Object'
        : typeof error;
  const code = errorCode(error);
  return code === undefined ? { name } : { name, code };
}

/** Thrown when no base URL is configured for HTTP delivery. */
export function noBaseUrlError(): Error {
  return Object.assign(
    new Error('Unable to resolve base URL for workflow queue.'),
    { code: 'ERR_WORKFLOW_REDIS_NO_BASE_URL' }
  );
}
