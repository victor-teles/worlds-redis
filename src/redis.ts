import { createHash } from 'node:crypto';
import { Redis } from 'ioredis';
import type { RedisWorldConfig } from './config.js';
import { scriptError } from './errors.js';

/** One Lua script, loaded with EVALSHA and re-sent with EVAL on NOSCRIPT. */
export interface LuaScript {
  readonly name: string;
  readonly source: string;
  readonly sha: string;
}

/**
 * Builds a script from source parts (shared preambles first). The name is
 * for error messages only.
 */
export function luaScript(name: string, ...parts: string[]): LuaScript {
  const source = parts.join('\n');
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

/** Runs a script whose reply holds strings and integers only. */
export async function evalScript(
  redis: Redis,
  script: LuaScript,
  keys: readonly string[],
  args: readonly ScriptArg[]
): Promise<unknown> {
  const argv = args.map(toArg);
  try {
    return await redis.evalsha(script.sha, keys.length, ...keys, ...argv);
  } catch (error) {
    if (!isNoScript(error)) throw error;
    return redis.eval(script.source, keys.length, ...keys, ...argv);
  }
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
  try {
    return await buffered.evalshaBuffer(
      script.sha,
      keys.length,
      ...keys,
      ...argv
    );
  } catch (error) {
    if (!isNoScript(error)) throw error;
    return buffered.evalBuffer(script.source, keys.length, ...keys, ...argv);
  }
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
  close(): Promise<void>;
}

export interface RedisConnections {
  /** The command connection shared by storage, queue and streamer. */
  readonly redis: Redis;
  readonly signals: Signals;
  close(): Promise<void>;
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

async function quit(redis: Redis): Promise<void> {
  if (redis.status === 'end') return;
  if (redis.status === 'wait') {
    redis.disconnect();
    return;
  }
  try {
    await redis.quit();
  } catch {
    redis.disconnect();
  }
}

function createSignals(source: Redis): Signals {
  let subscriber: Redis | undefined;
  const listeners = new Map<string, Set<(message: string) => void>>();

  function connection(): Redis {
    if (subscriber) return subscriber;
    const created = source.duplicate({
      lazyConnect: false,
      enableAutoPipelining: false,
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
    async close() {
      listeners.clear();
      pending.clear();
      const current = subscriber;
      subscriber = undefined;
      if (current) await quit(current);
    },
  };
}

export function createConnections(config: RedisWorldConfig): RedisConnections {
  const owned = config.redis === undefined;
  const redis =
    config.redis ??
    new Redis(config.url, {
      lazyConnect: true,
      connectionName: 'better-world-redis',
      // Commands issued in the same tick (concurrent creates, claims,
      // settles) go out as one write: measured ~30% more script calls/s and
      // ~40% less Redis CPU per call under 200-way concurrency. Order per
      // connection is unchanged.
      enableAutoPipelining: true,
    });
  if (owned) logConnectionErrors(redis, 'command connection');
  const signals = createSignals(redis);
  return {
    redis,
    signals,
    async close() {
      await signals.close();
      if (owned) await quit(redis);
    },
  };
}
