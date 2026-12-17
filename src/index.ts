import type { World, WorldCapabilities } from '@workflow/world';
import { mintedSpecVersion } from '@workflow/world';
import { type RedisWorldOptions, resolveConfig } from './config.js';
import type { WorldContext } from './context.js';
import {
  createDiagnostics,
  createHealth,
  type DiagnosticsRecorder,
  type RedisWorldHealth,
} from './diagnostics.js';
import { RunEncryptionError, resolveRunEncryption } from './encryption.js';
import { createKeys } from './keys.js';
import { createMaintenance, type MaintenanceTurn } from './maintenance.js';
import { createQueue, type RedisQueue } from './queue/queue.js';
import { createRecovery } from './queue/recovery.js';
import {
  createConnections,
  monotonicNow,
  observeScripts,
  settlesBy,
} from './redis.js';
import { createStorage } from './storage/index.js';
import { createStreamer, type RedisStreamer } from './streamer.js';

export type RedisWorld = Omit<World, 'registerHandler' | 'registerRoute'> &
  Pick<
    RedisQueue,
    | 'registerHandler'
    | 'registerRoute'
    | 'listParkedMessages'
    | 'redriveParkedMessage'
  > &
  Pick<RedisStreamer, 'checkedStreams' | 'streamOwnership'> & {
    start(): Promise<void>;
    close(): Promise<void>;
    /**
     * One bounded maintenance turn: releases finished runs' waits and hooks
     * and deletes expired retained hooks. Consuming processes run it on
     * their own; with `skipWorkers` everywhere, call it until `idle`.
     */
    runMaintenance(): Promise<MaintenanceTurn>;
    /**
     * This process's liveness and readiness, queue lag and Redis
     * pressure. Read-only, bounded and never throws: what Redis does not
     * answer comes back unknown. Starts no consumer. See the README's
     * "Health and diagnostics".
     */
    health(): Promise<RedisWorldHealth>;
  };

/**
 * Creates a Redis World. Options override the `WORKFLOW_REDIS_*`
 * environment variables (see `config.ts`).
 *
 * The Workflow CLI requires this named export; it is the default export too.
 */
export function createWorld(options: RedisWorldOptions = {}): RedisWorld {
  const config = resolveConfig(options);
  const encryption = encryptionOf(options);
  const connections = createConnections(config);
  const keys = createKeys(config.keyPrefix);
  // Opt-in: without a sink nothing records, observes or schedules.
  const diagnostics: DiagnosticsRecorder | undefined =
    config.diagnostics &&
    createDiagnostics(config.diagnostics, () => health.sample(diagnostics!));
  const unobserve =
    diagnostics &&
    observeScripts(connections.redis, (script, ms, ok, reloaded) => {
      diagnostics.count('redis.script_calls', {
        script,
        result: ok ? 'ok' : 'error',
      });
      diagnostics.time('redis.script_time', ms, { script });
      if (reloaded) diagnostics.count('redis.script_reloads', { script });
    });
  const ctx: WorldContext = {
    config,
    redis: connections.redis,
    keys,
    signals: connections.signals,
    now: () => Date.now(),
    ...(diagnostics && { diagnostics }),
  };
  const storage = createStorage(ctx);
  const streamer = createStreamer(ctx);
  const recovery = createRecovery(ctx, storage.runs);
  const maintenance = createMaintenance(ctx);
  // Every consuming process, started lazily or by start(), sweeps
  // periodically for work its producer recorded but never sent, and runs
  // bounded maintenance turns.
  const { consumerState, ...queue } = createQueue(ctx, {
    consumersStarted: () => {
      recovery.start();
      maintenance.start();
    },
  });
  const strict = config.deploymentRouting === 'strict';

  // Capabilities fail closed: each flag is set only once its contract is
  // implemented and tested.
  const capabilities: WorldCapabilities = {
    inBandFence: true,
    rateLimits: true,
    hookRetention: { active: true },
    maxConcurrency: true,
    atomicStartHook: { active: true },
    hookResumeDedup: true,
    hookForceClaim: true,
    dynamicWorkflowCode: true,
    // Only where a deployment id names one immutable build and the queue
    // delivers a pinned run's messages to that build alone; the runtime's
    // guard then re-routes a misrouted delivery instead of running it.
    ...(strict && { deploymentAffinity: true }),
  };

  let closing: Promise<void> | undefined;
  let closed = false;
  const health = createHealth({
    config,
    redis: connections.redis,
    keys,
    consumer: consumerState,
    lastRecoveryAt: recovery.lastSweptAt,
    closing: () => (closed ? 'closed' : closing ? 'draining' : 'open'),
    ...(diagnostics && { diagnostics: () => diagnostics.state() }),
  });

  return {
    specVersion: mintedSpecVersion(process.env, {
      inBandFence: capabilities.inBandFence === true,
      rateLimits: capabilities.rateLimits === true,
    }),
    capabilities,
    ...storage,
    ...streamer,
    ...queue,
    // Only when configured: without it the SDK stores payloads unencrypted.
    ...(encryption && {
      getEncryptionKeyForRun: encryption.getEncryptionKeyForRun,
    }),
    async start() {
      await queue.start();
      // This queue survives restarts, so no `queueLost`: a run's queued
      // messages still arrive. The sweep wakes only the runs whose
      // recorded work no message covers.
      if (!config.skipWorkers) await recovery.sweep(true);
    },
    runMaintenance: () => maintenance.turn(),
    health: () => health.check(),
    /**
     * Drains this process's deliveries (`drainTimeoutMs`), then closes
     * streams and the connections this World owns. Everything after the
     * drain shares one visibility timeout; whatever Redis has not answered
     * by then is dropped, and its leases lapse. Idempotent.
     */
    close() {
      closing ??= (async () => {
        const by =
          monotonicNow() + config.drainTimeoutMs + config.visibilityTimeoutMs;
        // All stop now and share the budget: the queue claims nothing more
        // while a sweep's page is still out, the sweep sends no more wakes,
        // and maintenance starts no more pages. Runs and streams stay usable
        // while deliveries drain.
        await Promise.all([
          settlesBy(recovery.close(), by),
          settlesBy(maintenance.close(), by),
          queue.close(by),
        ]);
        await settlesBy(streamer.close(), by);
        await connections.close(by);
        closed = true;
        unobserve?.();
        diagnostics?.close();
      })();
      return closing;
    },
  };
}

/**
 * The run key provider, before any connection: invalid encryption settings
 * throw here. The SDK's world loader replaces a `createWorld` error with a
 * generic one, so the reason, which never contains key material, is also
 * logged.
 */
function encryptionOf(options: RedisWorldOptions) {
  try {
    return resolveRunEncryption(options.encryption);
  } catch (error) {
    if (error instanceof RunEncryptionError) {
      console.error(`[better-world-redis] ${error.message}`);
    }
    throw error;
  }
}

export default createWorld;
export type {
  RedisWorldConfig,
  RedisWorldOptions,
  RetentionConfig,
} from './config.js';
export {
  type ConsumerHealth,
  DIAGNOSTIC_METRICS,
  type DiagnosticKind,
  type DiagnosticName,
  type DiagnosticSignal,
  type DiagnosticsOptions,
  type DiagnosticsSink,
  type DiagnosticsState,
  type DiagnosticUnit,
  type EvictionPolicyStatus,
  type HealthFlags,
  type QueueHealth,
  type RedisPressure,
  type RedisWorldHealth,
} from './diagnostics.js';
export {
  deriveRunKey,
  RUN_KEY_LABEL,
  RUN_KEY_SCHEDULE_FORMAT,
  RunEncryptionError,
  type RunEncryptionErrorCode,
  type RunEncryptionOptions,
  type RunKeySchedule,
  type RunKeyVersion,
  runKeyCheck,
  runKeyScheduleSha256,
} from './encryption.js';
export type {
  MaintenancePage,
  MaintenanceTask,
  MaintenanceTurn,
} from './maintenance.js';
export type {
  QueueTargetOptions,
  ResponseMode,
} from './queue/handler.js';
export type {
  FailureReason,
  ListParkedOptions,
  ParkedMessage,
  ParkedPage,
  ParkReason,
  RedriveRequest,
  RedriveStatus,
} from './queue/parked.js';
export {
  type CheckedStreamEntry,
  type CheckedStreamOptions,
  type CheckedStreams,
  isStreamAccessDenied,
  STREAM_ACCESS_DENIED,
  STREAM_OWNERSHIP_CONFLICT,
  type StreamOwnership,
  userStreamName,
} from './streamer.js';
