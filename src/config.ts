import type { Redis } from 'ioredis';
import type { DiagnosticsConfig, DiagnosticsOptions } from './diagnostics.js';
import type { RunEncryptionOptions } from './encryption.js';

/** Resolved configuration of one World instance. */
export interface RedisWorldConfig {
  /** Connection URL, used when no `redis` instance is passed. */
  url: string;
  /** Namespace of every key this World reads or writes (`P` in the docs). */
  keyPrefix: string;
  /** An existing connection. The World uses it and never closes it. */
  redis?: Redis;
  /** In-flight deliveries per process. */
  workerConcurrency: number;
  /** Fallback poll for due queue messages, in milliseconds. */
  pollIntervalMs: number;
  /** Delivery lease, in milliseconds; renewed at a third of it. */
  visibilityTimeoutMs: number;
  /**
   * Longest wait for one delivery's answer, in milliseconds; `0` (the
   * default) waits as long as the handler runs, since a delivery runs
   * inline steps before it answers. A delivery cut off by this deadline has
   * an uncertain effect: it is retried as a counted failure.
   */
  deliveryTimeoutMs: number;
  /**
   * How long `close()` lets active deliveries finish, in milliseconds,
   * while it keeps renewing their leases and claims nothing new. `0` (the
   * default) cancels them at once and gives their messages back. Deliveries
   * still running at the deadline are cancelled and given back the same
   * way; `close()` then takes at most one more `visibilityTimeoutMs` to
   * settle, release and disconnect.
   */
  drainTimeoutMs: number;
  /** `true`: this process never consumes queue messages. */
  skipWorkers: boolean;
  /** Returned by `getDeploymentId()`; `'redis'` when unset. */
  deploymentId?: string;
  /**
   * `'shared'` (the default): every consumer on this Redis and key prefix
   * takes any deployment's messages, as one replay-compatible build.
   * `'strict'`: this process's consumers take only messages of runs pinned
   * to `deploymentId`, which must name one immutable build (not `'redis'`,
   * not `'latest'`, no `@` version tag), and the World declares
   * `capabilities.deploymentAffinity`. See the README's "Deployments".
   */
  deploymentRouting: DeploymentRouting;
  /**
   * How often a consuming process looks for runs whose recorded work no
   * wake covers (a producer that stopped between its write and its send),
   * in milliseconds; `0` turns the periodic sweep off. `start()` sweeps
   * once regardless. One process sweeps at a time.
   */
  recoveryIntervalMs: number;
  /**
   * How long recorded work may stay uncovered before a sweep wakes its
   * run, in milliseconds: its producer's own wake is usually on its way.
   */
  recoveryGraceMs: number;
  /**
   * Opt-in signals: absent (the default), the World records nothing and
   * starts no timer. `health()` works either way. See the README's
   * "Health and diagnostics".
   */
  diagnostics?: DiagnosticsConfig;
  /**
   * Opt-in deletion of finished runs by this process's maintenance; both
   * unset (the default), nothing is deleted. See the README's "Data
   * retention and pruning".
   */
  retention: RetentionConfig;
}

/**
 * How long after a run finished (its `completedAt`, World clock) this
 * process's maintenance deletes it. Each is at least
 * {@link MIN_RETENTION_MS}; with both, `deleteRunAfterMs` is at least
 * `deleteDataAfterMs`.
 */
export interface RetentionConfig {
  /** Delete a finished run's payloads this long after it finished (ms). Records stay. */
  deleteDataAfterMs?: number;
  /** Delete everything about a finished run this long after it finished (ms). */
  deleteRunAfterMs?: number;
}

export type DeploymentRouting = 'shared' | 'strict';

export type RedisWorldOptions = Partial<
  Omit<RedisWorldConfig, 'diagnostics'>
> & {
  /**
   * Opt-in diagnostics: a sink that receives coalesced, allowlisted
   * signals in batches. Options only: a sink is code.
   */
  diagnostics?: DiagnosticsOptions;
  /**
   * Opt-in run encryption (off by default). Overrides the
   * `WORKFLOW_REDIS_ENCRYPTION_*` variables. Validated when the World is
   * created and kept out of `RedisWorldConfig`: its secrets live only in
   * the key provider. See the README's "Run encryption".
   */
  encryption?: RunEncryptionOptions;
};

export const DEFAULT_REDIS_URL = 'redis://localhost:6379';
export const DEFAULT_KEY_PREFIX = 'workflow';
export const DEFAULT_DEPLOYMENT_ID = 'redis';
export const DEFAULT_RECOVERY_INTERVAL_MS = 60_000;
export const DEFAULT_RECOVERY_GRACE_MS = 15_000;
export const DEFAULT_DIAGNOSTICS_FLUSH_INTERVAL_MS = 10_000;
export const DEFAULT_DIAGNOSTICS_SAMPLE_INTERVAL_MS = 60_000;
/**
 * The shortest deletion setting. Zero retention already deletes at once,
 * and a caller that reads a result right after the finish must find it.
 */
export const MIN_RETENTION_MS = 60_000;
/**
 * The longest deletion setting: the largest offset a JavaScript `Date`
 * can hold. The value is compared with timestamps, never used as a timer.
 */
export const MAX_RETENTION_MS = 8_640_000_000_000_000;

/**
 * A deployment id strict routing accepts. The Lua `routable` check in
 * `lua/queue.ts`, which decides which messages get deployment indexes,
 * admits these characters and `@` (a stored run may name a tagged id).
 */
const DEPLOYMENT_ID = /^[A-Za-z0-9._-]{1,128}$/;

/**
 * Whether `id` can name a pinned build for strict routing. The default
 * `'redis'`, `'latest'` and version-tagged ids (`dpl_local@5.0.0`) are
 * synthetic: they name no fixed build.
 */
export function isStrictDeploymentId(id: unknown): id is string {
  return (
    typeof id === 'string' &&
    DEPLOYMENT_ID.test(id) &&
    id !== DEFAULT_DEPLOYMENT_ID &&
    id !== 'latest'
  );
}

type Env = Record<string, string | undefined>;

// Node schedules longer timer delays at 1 ms.
const MAX_TIMER_MS = 2 ** 31 - 1;

function positiveInt(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function nonNegativeInt(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : undefined;
}

/**
 * A nonnegative integer from the environment; a value that is set but
 * invalid throws, since ignoring it would silently change shutdown.
 */
function nonNegativeEnv(
  name: string,
  value: string | undefined
): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = nonNegativeInt(value);
  if (parsed === undefined) {
    throw new Error(
      `Invalid ${name} ${JSON.stringify(value)}: use a nonnegative integer`
    );
  }
  return parsed;
}

function nonEmpty(value: string | undefined): string | undefined {
  return value === undefined || value === '' ? undefined : value;
}

/**
 * Options win over the environment, which wins over the defaults. Every
 * environment variable this World reads is read here, once per instance,
 * except the encryption ones (`encryption.ts`), whose secrets must not
 * reach the resolved configuration.
 */
export function resolveConfig(
  options: RedisWorldOptions = {},
  env: Env = process.env
): RedisWorldConfig {
  const keyPrefix =
    options.keyPrefix ??
    nonEmpty(env.WORKFLOW_REDIS_KEY_PREFIX) ??
    DEFAULT_KEY_PREFIX;
  if (/[{}\s]/.test(keyPrefix)) {
    throw new Error(
      `Invalid Redis key prefix ${JSON.stringify(keyPrefix)}: it may not contain braces or whitespace`
    );
  }
  const deliveryTimeoutMs =
    options.deliveryTimeoutMs ??
    nonNegativeEnv(
      'WORKFLOW_REDIS_DELIVERY_TIMEOUT_MS',
      env.WORKFLOW_REDIS_DELIVERY_TIMEOUT_MS
    ) ??
    0;
  if (
    !Number.isSafeInteger(deliveryTimeoutMs) ||
    deliveryTimeoutMs < 0 ||
    deliveryTimeoutMs > MAX_TIMER_MS
  ) {
    throw new Error(
      `Invalid deliveryTimeoutMs ${String(deliveryTimeoutMs)}: use an integer from 0 to ${MAX_TIMER_MS}`
    );
  }
  const drainTimeoutMs =
    options.drainTimeoutMs ??
    nonNegativeEnv(
      'WORKFLOW_REDIS_DRAIN_TIMEOUT_MS',
      env.WORKFLOW_REDIS_DRAIN_TIMEOUT_MS
    ) ??
    0;
  if (
    !Number.isSafeInteger(drainTimeoutMs) ||
    drainTimeoutMs < 0 ||
    drainTimeoutMs > MAX_TIMER_MS
  ) {
    throw new Error(
      `Invalid drainTimeoutMs ${String(drainTimeoutMs)}: use an integer from 0 to ${MAX_TIMER_MS}`
    );
  }
  const deploymentId =
    options.deploymentId ?? nonEmpty(env.WORKFLOW_REDIS_DEPLOYMENT_ID);
  const deploymentRouting =
    options.deploymentRouting ??
    nonEmpty(env.WORKFLOW_REDIS_DEPLOYMENT_ROUTING) ??
    'shared';
  if (deploymentRouting !== 'shared' && deploymentRouting !== 'strict') {
    throw new Error(
      `Invalid deploymentRouting ${JSON.stringify(deploymentRouting)}: use 'shared' or 'strict'`
    );
  }
  if (deploymentRouting === 'strict' && !isStrictDeploymentId(deploymentId)) {
    throw new Error(
      `deploymentRouting 'strict' needs deploymentId to name one immutable build (letters, digits, '.', '_' or '-'; not 'redis' or 'latest'), not ${JSON.stringify(deploymentId)}`
    );
  }
  const recoveryIntervalMs = timerOption(
    'recoveryIntervalMs',
    options.recoveryIntervalMs ??
      nonNegativeEnv(
        'WORKFLOW_REDIS_RECOVERY_INTERVAL_MS',
        env.WORKFLOW_REDIS_RECOVERY_INTERVAL_MS
      ) ??
      DEFAULT_RECOVERY_INTERVAL_MS
  );
  const recoveryGraceMs = timerOption(
    'recoveryGraceMs',
    options.recoveryGraceMs ??
      nonNegativeEnv(
        'WORKFLOW_REDIS_RECOVERY_GRACE_MS',
        env.WORKFLOW_REDIS_RECOVERY_GRACE_MS
      ) ??
      DEFAULT_RECOVERY_GRACE_MS
  );
  const retention = resolveRetention(options.retention, env);
  return {
    ...(options.diagnostics && {
      diagnostics: resolveDiagnostics(options.diagnostics),
    }),
    retention,
    url:
      options.url ??
      nonEmpty(env.WORKFLOW_REDIS_URL) ??
      nonEmpty(env.REDIS_URL) ??
      DEFAULT_REDIS_URL,
    keyPrefix,
    redis: options.redis,
    workerConcurrency:
      options.workerConcurrency ??
      positiveInt(env.WORKFLOW_REDIS_WORKER_CONCURRENCY) ??
      50,
    pollIntervalMs:
      options.pollIntervalMs ??
      positiveInt(env.WORKFLOW_REDIS_POLL_INTERVAL_MS) ??
      500,
    visibilityTimeoutMs:
      options.visibilityTimeoutMs ??
      positiveInt(env.WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS) ??
      30_000,
    deliveryTimeoutMs,
    drainTimeoutMs,
    skipWorkers: options.skipWorkers ?? env.WORKFLOW_REDIS_SKIP_WORKERS === '1',
    deploymentId,
    deploymentRouting,
    recoveryIntervalMs,
    recoveryGraceMs,
  };
}

function resolveDiagnostics(options: DiagnosticsOptions): DiagnosticsConfig {
  if (typeof options.sink !== 'function') {
    throw new Error('diagnostics.sink must be a function');
  }
  const flushIntervalMs = timerOption(
    'diagnostics.flushIntervalMs',
    options.flushIntervalMs ?? DEFAULT_DIAGNOSTICS_FLUSH_INTERVAL_MS
  );
  if (flushIntervalMs === 0) {
    throw new Error(
      'Invalid diagnostics.flushIntervalMs 0: use a positive integer'
    );
  }
  return {
    sink: options.sink,
    flushIntervalMs,
    sampleIntervalMs: timerOption(
      'diagnostics.sampleIntervalMs',
      options.sampleIntervalMs ?? DEFAULT_DIAGNOSTICS_SAMPLE_INTERVAL_MS
    ),
  };
}

/**
 * Each setting from its option, else its environment variable. A value
 * that is set but invalid throws: a typo must neither turn deletion off nor
 * make it delete sooner.
 */
function resolveRetention(
  options: RetentionConfig | undefined,
  env: Env
): RetentionConfig {
  if (
    options !== undefined &&
    (options === null || typeof options !== 'object')
  ) {
    throw new Error('retention must be an object');
  }
  const setting = (
    name: keyof RetentionConfig,
    envName: string
  ): number | undefined => {
    const option = options?.[name];
    if (option !== undefined) return retentionMs(`retention.${name}`, option);
    const raw = env[envName];
    if (raw === undefined || raw.trim() === '') return undefined;
    return retentionMs(envName, /^\d+$/.test(raw.trim()) ? Number(raw) : raw);
  };
  const deleteDataAfterMs = setting(
    'deleteDataAfterMs',
    'WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS'
  );
  const deleteRunAfterMs = setting(
    'deleteRunAfterMs',
    'WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS'
  );
  if (
    deleteDataAfterMs !== undefined &&
    deleteRunAfterMs !== undefined &&
    deleteRunAfterMs < deleteDataAfterMs
  ) {
    throw new Error(
      `Invalid retention: deleteRunAfterMs (${deleteRunAfterMs}) must be at least deleteDataAfterMs (${deleteDataAfterMs})`
    );
  }
  return {
    ...(deleteDataAfterMs !== undefined && { deleteDataAfterMs }),
    ...(deleteRunAfterMs !== undefined && { deleteRunAfterMs }),
  };
}

function retentionMs(name: string, value: unknown): number {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value < MIN_RETENTION_MS ||
    value > MAX_RETENTION_MS
  ) {
    throw new Error(
      `Invalid ${name} ${JSON.stringify(value) ?? String(value)}: use an integer number of milliseconds from ${MIN_RETENTION_MS} (one minute) to ${MAX_RETENTION_MS}`
    );
  }
  return value;
}

function timerOption(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMER_MS) {
    throw new Error(
      `Invalid ${name} ${String(value)}: use an integer from 0 to ${MAX_TIMER_MS}`
    );
  }
  return value;
}
