import type { Redis } from 'ioredis';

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
  /** `true`: this process never consumes queue messages. */
  skipWorkers: boolean;
  /** Returned by `getDeploymentId()`; `'redis'` when unset. */
  deploymentId?: string;
}

export type RedisWorldOptions = Partial<RedisWorldConfig>;

export const DEFAULT_REDIS_URL = 'redis://localhost:6379';
export const DEFAULT_KEY_PREFIX = 'workflow';
export const DEFAULT_DEPLOYMENT_ID = 'redis';

type Env = Record<string, string | undefined>;

function positiveInt(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function nonEmpty(value: string | undefined): string | undefined {
  return value === undefined || value === '' ? undefined : value;
}

/**
 * Options win over the environment, which wins over the defaults. Every
 * environment variable this World reads is read here, once per instance.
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
    skipWorkers: options.skipWorkers ?? env.WORKFLOW_REDIS_SKIP_WORKERS === '1',
    deploymentId:
      options.deploymentId ?? nonEmpty(env.WORKFLOW_REDIS_DEPLOYMENT_ID),
  };
}
