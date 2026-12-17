import { createHash } from 'node:crypto';
import { MaxRetriesPerRequestError, Redis } from 'ioredis';
import type { RedisWorldConfig } from './config.js';
import { scriptError, UnknownWriteError } from './errors.js';

export const WRITE_TIMEOUT_MS = 10_000;

function lostResponse(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  if (
    error instanceof MaxRetriesPerRequestError ||
    error.name === 'AbortError'
  ) {
    return true;
  }
  return (
    error.message === 'Connection is closed.' ||
    error.message === 'Command timed out' ||
    error.message.startsWith('Socket timeout.') ||
    ('code' in error &&
      ['ECONNRESET', 'EPIPE', 'ETIMEDOUT'].includes(String(error.code)))
  );
}

/** Losing a response proves neither success nor failure. Never resend here. */
export async function writeOnce<T>(
  name: string,
  command: Promise<T>
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new UnknownWriteError(name)),
      WRITE_TIMEOUT_MS
    );
  });
  try {
    return await Promise.race([command, timeout]);
  } catch (error) {
    if (lostResponse(error)) throw new UnknownWriteError(name);
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

/** One Lua script, loaded with EVALSHA and re-sent with EVAL on NOSCRIPT. */
export interface LuaScript {
  readonly name: string;
  readonly source: string;
  readonly sha: string;
}

/** Every script name, fixed when the modules load: a finite label set. */
const names = new Set<string>();

export function scriptNames(): ReadonlySet<string> {
  return names;
}

/**
 * Sees each script call on one connection once, a NOSCRIPT resend
 * included: its total time by this process's monotonic clock, whether it
 * succeeded, and whether the script had to be resent.
 */
export type ScriptObserver = (
  name: string,
  ms: number,
  ok: boolean,
  reloaded: boolean
) => void;

const observers = new WeakMap<Redis, Set<ScriptObserver>>();

/**
 * Observes the script calls on `redis` until the returned function is
 * called. Worlds that share a caller's connection see each other's calls.
 */
export function observeScripts(
  redis: Redis,
  observer: ScriptObserver
): () => void {
  let set = observers.get(redis);
  if (!set) {
    set = new Set();
    observers.set(redis, set);
  }
  set.add(observer);
  return () => {
    set.delete(observer);
  };
}

/**
 * Builds a script from source parts (shared preambles first). The name is
 * for error messages and the `script` diagnostics label: keep it fixed.
 */
export function luaScript(name: string, ...parts: string[]): LuaScript {
  const source = parts.join('\n');
  names.add(name);
  return {
    name,
    source,
    sha: createHash('sha1').update(source).digest('hex'),
  };
}

export type ScriptArg = string | number | Buffer | Uint8Array;

function toArg(value: ScriptArg): string | Buffer {
  if (typeof value === 'number') return String(value);
  if (typeof value === 'string' || Buffer.isBuffer(value)) return value;
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
}

function isNoScript(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith('NOSCRIPT');
}

/**
 * Sends `script` by SHA, and once more in full on NOSCRIPT: one logical
 * call for observers.
 */
async function callScript(
  redis: Redis,
  script: LuaScript,
  bySha: () => Promise<unknown>,
  bySource: () => Promise<unknown>
): Promise<unknown> {
  const watching = observers.get(redis);
  if (!watching?.size) {
    try {
      return await bySha();
    } catch (error) {
      if (!isNoScript(error)) throw error;
      return bySource();
    }
  }
  const startedAt = monotonicNow();
  let ok = false;
  let reloaded = false;
  try {
    let reply: unknown;
    try {
      reply = await bySha();
    } catch (error) {
      if (!isNoScript(error)) throw error;
      reloaded = true;
      reply = await bySource();
    }
    ok = true;
    return reply;
  } finally {
    const ms = monotonicNow() - startedAt;
    for (const observer of watching) {
      try {
        observer(script.name, ms, ok, reloaded);
      } catch {
        // An observer never fails a script call.
      }
    }
  }
}

/** Runs a script whose reply holds strings and integers only. */
export async function evalScript(
  redis: Redis,
  script: LuaScript,
  keys: readonly string[],
  args: readonly ScriptArg[]
): Promise<unknown> {
  const argv = args.map(toArg);
  return callScript(
    redis,
    script,
    () => redis.evalsha(script.sha, keys.length, ...keys, ...argv),
    () => redis.eval(script.source, keys.length, ...keys, ...argv)
  );
}

/** Runs a script whose reply holds binary values: bulk strings come back as Buffers. */
export async function evalScriptBuffer(
  redis: Redis,
  script: LuaScript,
  keys: readonly string[],
  args: readonly ScriptArg[]
): Promise<unknown> {
  const argv = args.map(toArg);
  // Not `callBuffer('evalsha', ...)`: with auto-pipelining, ioredis 6.1.1
  // re-adds the command name only for `call`, so `callBuffer` would send
  // the SHA as the command.
  const buffered = redis as unknown as BufferScripts;
  return callScript(
    redis,
    script,
    () => buffered.evalshaBuffer(script.sha, keys.length, ...keys, ...argv),
    () => buffered.evalBuffer(script.source, keys.length, ...keys, ...argv)
  );
}

/** ioredis's Buffer-reply script commands, present at runtime but untyped. */
interface BufferScripts {
  evalshaBuffer(
    sha: string,
    numKeys: number,
    ...args: (string | Buffer)[]
  ): Promise<unknown>;
  evalBuffer(
    source: string,
    numKeys: number,
    ...args: (string | Buffer)[]
  ): Promise<unknown>;
}

function asText(value: unknown): string {
  if (Buffer.isBuffer(value)) return value.toString('utf8');
  return String(value);
}

/**
 * Unwraps a tagged script reply: `{ 'ok', ... }` returns the values after
 * the tag; `{ 'err', code, message, extrasJson? }` throws the mapped error
 * (see `scriptError`). Scripts never use `error()` for an expected refusal.
 */
export function unwrapReply(script: LuaScript, reply: unknown): unknown[] {
  if (!Array.isArray(reply) || reply.length === 0) {
    throw new Error(`Script ${script.name} returned an untagged reply`);
  }
  const tag = asText(reply[0]);
  if (tag === 'ok') return reply.slice(1);
  if (tag === 'err') {
    const extras =
      reply[3] === undefined || reply[3] === null
        ? {}
        : (JSON.parse(asText(reply[3])) as Record<string, unknown>);
    throw scriptError(asText(reply[1]), asText(reply[2] ?? ''), extras);
  }
  throw new Error(`Script ${script.name} returned unknown tag ${tag}`);
}

/** Pub/sub wake-ups. Signals only: a listener must reread state. */
export interface Signals {
  subscribe(
    channel: string,
    listener: (message: string) => void
  ): Promise<() => void>;
  /** Closes the subscriber connection, dropping it at `deadline`. */
  close(deadline?: number): Promise<void>;
  /**
   * Whether the subscriber connection is up now; `true` before any
   * subscription opened it. Optional: test doubles may omit it.
   */
  connected?(): boolean;
}

export interface RedisConnections {
  /** The command connection shared by storage, queue and streamer. */
  readonly redis: Redis;
  readonly signals: Signals;
  /**
   * Closes the connections this World owns, dropping any that has not
   * closed by `deadline` (by {@link monotonicNow}). A connection passed in
   * as `redis` is never closed.
   */
  close(deadline?: number): Promise<void>;
}

const ERROR_LOG_INTERVAL_MS = 30_000;

function logConnectionErrors(redis: Redis, label: string): void {
  let lastLoggedAt = 0;
  redis.on('error', (error: Error) => {
    const now = Date.now();
    if (now - lastLoggedAt < ERROR_LOG_INTERVAL_MS) return;
    lastLoggedAt = now;
    console.warn(`[better-world-redis] ${label}: ${error.message}`);
  });
}

/** The longest wait for a `QUIT` reply before dropping the socket. */
const QUIT_GRACE_MS = 2_000;

/** This process's monotonic clock, in milliseconds: deadlines use it. */
export const monotonicNow = (): number => performance.now();

/**
 * Waits for `work` until `deadline` (by {@link monotonicNow}) and reports
 * whether it settled in time. `work` keeps running either way; its
 * rejection is never unhandled.
 */
export async function settlesBy(
  work: Promise<unknown> | undefined,
  deadline: number
): Promise<boolean> {
  if (work === undefined) return true;
  const done = work.then(
    () => true,
    () => true
  );
  const remaining = deadline - monotonicNow();
  if (!(remaining > 0)) return Promise.race([done, Promise.resolve(false)]);
  if (remaining === Number.POSITIVE_INFINITY) return done;
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<boolean>((resolve) => {
    timer = setTimeout(() => resolve(false), remaining);
  });
  try {
    return await Promise.race([done, late]);
  } finally {
    clearTimeout(timer);
  }
}

/** Closes an owned connection, dropping it once `deadline` passes. */
async function quit(redis: Redis, deadline: number): Promise<void> {
  if (redis.status === 'end') return;
  if (redis.status !== 'ready') {
    redis.disconnect();
    return;
  }
  // A stalled connection may never answer QUIT either.
  // A timeout can itself reject QUIT. Disconnect once, not again when
  // ioredis reports that rejection on the already closed socket.
  let rejected = false;
  const quitting = redis.quit().catch(() => {
    rejected = true;
  });
  const by = Math.min(deadline, monotonicNow() + QUIT_GRACE_MS);
  if (!(await settlesBy(quitting, by)) || rejected) redis.disconnect();
}

function createSignals(source: Redis): Signals {
  let subscriber: Redis | undefined;
  const listeners = new Map<string, Set<(message: string) => void>>();

  function connection(): Redis {
    if (subscriber) return subscriber;
    const created = source.duplicate({
      lazyConnect: false,
      enableAutoPipelining: false,
      // SUBSCRIBE is issued immediately, while this new socket connects.
      enableOfflineQueue: true,
      // This socket owns its subscriptions even when the caller disables
      // automatic resubscription on the command client.
      autoResubscribe: true,
      retryStrategy: (attempt: number) =>
        Math.min(2_000, 100 * 2 ** Math.min(5, attempt - 1)) *
        (0.5 + Math.random() / 2),
    });
    logConnectionErrors(created, 'subscriber connection');
    created.on('message', (channel: string, message: string) => {
      for (const listener of listeners.get(channel) ?? []) {
        try {
          listener(message);
        } catch (error) {
          console.error('[better-world-redis] signal listener threw', error);
        }
      }
    });
    subscriber = created;
    return created;
  }

  // The SUBSCRIBE in flight per channel: a second listener waits for it
  // too, so no caller returns before its channel is live.
  const pending = new Map<string, Promise<unknown>>();

  return {
    async subscribe(channel, listener) {
      let set = listeners.get(channel);
      if (!set) {
        set = new Set();
        listeners.set(channel, set);
        const subscribed = connection()
          .subscribe(channel)
          .finally(() => {
            if (pending.get(channel) === subscribed) pending.delete(channel);
          });
        pending.set(channel, subscribed);
      }
      set.add(listener);
      try {
        await pending.get(channel);
      } catch (error) {
        // A failed SUBSCRIBE: forget the channel so the next call retries.
        set.delete(listener);
        if (set.size === 0 && listeners.get(channel) === set) {
          listeners.delete(channel);
        }
        throw error;
      }
      return () => {
        const current = listeners.get(channel);
        if (!current?.delete(listener) || current.size > 0) return;
        listeners.delete(channel);
        subscriber?.unsubscribe(channel).catch(() => {});
      };
    },
    connected() {
      return subscriber === undefined || subscriber.status === 'ready';
    },
    async close(deadline = monotonicNow() + QUIT_GRACE_MS) {
      // Do not queue QUIT behind a SUBSCRIBE that may never answer.
      const subscribing = pending.size > 0;
      listeners.clear();
      pending.clear();
      const current = subscriber;
      subscriber = undefined;
      if (subscribing) current?.disconnect();
      else if (current) await quit(current, deadline);
    },
  };
}

function commandClient(config: RedisWorldConfig): Redis {
  const client = config.redis;
  if (client) {
    const { autoResendUnfulfilledCommands, reconnectOnError } = client.options;
    if (!autoResendUnfulfilledCommands && !reconnectOnError) return client;
    // Never change the caller's replay policy. duplicate() copies constructor
    // options, but SELECT may have changed the active database since then.
    const duplicate = client.duplicate({
      db: client.condition?.select ?? client.options.db,
      autoResendUnfulfilledCommands: false,
      // ioredis interprets 2 as "reconnect AND resend". Keep the reconnect.
      reconnectOnError: reconnectOnError
        ? (error: Error) => Boolean(reconnectOnError(error))
        : null,
    });
    if (!client.options.enableOfflineQueue) {
      // The caller can await its own connection, but cannot await our private
      // duplicate. Accept commands during its first handshake only. Flush
      // them on the first failed connection rather than waiting for retries.
      const { maxRetriesPerRequest } = duplicate.options;
      duplicate.options.enableOfflineQueue = true;
      duplicate.options.maxRetriesPerRequest = 0;
      const restore = () => {
        duplicate.options.enableOfflineQueue = false;
        duplicate.options.maxRetriesPerRequest = maxRetriesPerRequest;
        duplicate.off('ready', restore);
        duplicate.off('close', restore);
      };
      duplicate.once('ready', restore);
      duplicate.once('close', restore);
    }
    return duplicate;
  }
  const owned = new Redis(config.url, {
    lazyConnect: true,
    connectionName: 'better-world-redis',
    // Commands issued in the same tick (concurrent creates, claims,
    // settles) go out as one write: measured ~30% more script calls/s and
    // ~40% less Redis CPU per call under 200-way concurrency. Order per
    // connection is unchanged.
    enableAutoPipelining: true,
  });
  // ioredis gives URL query parameters precedence over constructor options.
  owned.options.autoResendUnfulfilledCommands = false;
  return owned;
}

export function createConnections(config: RedisWorldConfig): RedisConnections {
  const redis = commandClient(config);
  const owned = redis !== config.redis;
  if (owned) logConnectionErrors(redis, 'command connection');
  const signals = createSignals(redis);
  return {
    redis,
    signals,
    async close(deadline = monotonicNow() + QUIT_GRACE_MS) {
      await signals.close(deadline);
      if (owned) await quit(redis, deadline);
    },
  };
}
