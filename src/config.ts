import type { Redis } from 'ioredis';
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
}

export type DeploymentRouting = 'shared' | 'strict';

export type RedisWorldOptions = Partial<RedisWorldConfig> & {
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
  return {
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

function timerOption(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMER_MS) {
    throw new Error(
      `Invalid ${name} ${String(value)}: use an integer from 0 to ${MAX_TIMER_MS}`
    );
  }
  return value;
}
