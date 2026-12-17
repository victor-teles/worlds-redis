import type { Redis } from 'ioredis';
import type { RedisWorldConfig } from './config.js';
import type { Keys } from './keys.js';
import { QUEUE_HEALTH } from './lua/queue.js';
import type { MaintenanceTask } from './maintenance.js';
import type {
  FailureReason,
  ParkReason,
  RedriveStatus,
} from './queue/parked.js';
import {
  evalScript,
  monotonicNow,
  scriptNames,
  settlesBy,
  unwrapReply,
} from './redis.js';

/**
 * Every metric this World reports, with its kind, unit and the only label
 * values it may carry. No name or label value is built from data: a value
 * outside its list is reported as `other`. Run ids, message ids, queue
 * names, URLs, payloads and error text never appear.
 */
export const DIAGNOSTIC_METRICS = {
  // Claims and deliveries (this process).
  'queue.claim_loops': counter({
    result: ['claimed', 'idle', 'failed'],
  }),
  'queue.claimed': counter(),
  'queue.reruns': counter(),
  'queue.handoffs': counter(),
  'queue.retries': counter({ reason: failureReasons() }),
  'queue.target_pauses': counter({ reason: failureReasons() }),
  'queue.lease_losses': counter({ cause: ['lost', 'overdue'] }),
  'queue.parks': counter({ reason: parkReasons() }),
  'queue.redrives': counter({ status: redriveStatuses() }),
  'queue.drain_timeouts': counter(),
  'queue.subscription_failures': counter(),
  'queue.renewal_failures': counter(),
  'queue.delivery_time': timing(),
  // Script calls on the command connection; a NOSCRIPT resend is one call.
  'redis.script_calls': counter({ script: 'scripts', result: ['ok', 'error'] }),
  'redis.script_time': timing({ script: 'scripts' }),
  'redis.script_reloads': counter({ script: 'scripts' }),
  // Background work.
  'recovery.sweeps': counter({
    status: ['swept', 'busy', 'later', 'lost', 'stopped'],
  }),
  'recovery.recovered': counter(),
  'maintenance.pages': counter({ task: maintenanceTasks() }),
  'maintenance.removed': counter({ task: maintenanceTasks() }),
  // Runs a deletion setting kept: a stream not provably theirs.
  'maintenance.unresolved': counter({ task: ['deleteData', 'deleteRuns'] }),
  'maintenance.failures': counter(),
  // Sampled every `sampleIntervalMs` (see `RedisWorldHealth`).
  'health.live': gauge('flag'),
  'health.ready': gauge('flag'),
  'queue.depth': gauge('count', {
    state: ['eligible', 'scheduled', 'inflight', 'expired_leases', 'parked'],
  }),
  'queue.oldest_eligible_age': gauge('ms'),
  'queue.oldest_parked_age': gauge('ms'),
  'queue.active_deliveries': gauge('count'),
  'queue.oldest_delivery_age': gauge('ms'),
  'maintenance.lag': gauge('ms', { task: ['cleanup', 'expire', 'purge'] }),
  'redis.memory_used': gauge('bytes'),
  'redis.memory_max': gauge('bytes'),
  'redis.evicted_keys': counter(),
  'redis.replica_lag': gauge('s'),
  'redis.clock_skew': gauge('ms'),
  'redis.eviction_policy_unsafe': gauge('flag'),
  'redis.persistence_failing': gauge('flag'),
  // The diagnostics pipeline itself.
  'diagnostics.dropped': counter(),
  'diagnostics.sink_failures': counter(),
} as const satisfies Record<string, MetricDefinition>;

export type DiagnosticName = keyof typeof DIAGNOSTIC_METRICS;
export type DiagnosticKind = 'counter' | 'gauge' | 'timing';
/** `flag`: 1 or 0. `s`: whole seconds, as Redis reports replica lag. */
export type DiagnosticUnit = 'count' | 'ms' | 's' | 'bytes' | 'flag';

/**
 * One coalesced series of one flush. `counter`: increments since the
 * previous batch. `gauge`: the latest value. `timing`: `value` is the sum
 * of `count` observations, `max` the largest, in milliseconds.
 */
export interface DiagnosticSignal {
  readonly name: DiagnosticName;
  readonly kind: DiagnosticKind;
  readonly unit: DiagnosticUnit;
  readonly value: number;
  readonly count?: number;
  readonly max?: number;
  readonly labels: Readonly<Record<string, string>>;
}

/**
 * Receives one batch per flush. It runs outside every delivery: a sink
 * that throws, rejects or never settles costs signals, never work. While a
 * returned promise is pending no other batch is sent; signals coalesce in
 * the meantime, and series beyond the bound are counted as dropped.
 */
export type DiagnosticsSink = (batch: readonly DiagnosticSignal[]) => unknown;

export interface DiagnosticsOptions {
  sink: DiagnosticsSink;
  /** How often coalesced signals go to the sink, in ms (default 10 s). */
  flushIntervalMs?: number;
  /**
   * How often a used World samples its health (queue snapshot and Redis
   * INFO) into gauges, in ms (default 60 s); `0` turns sampling off.
   */
  sampleIntervalMs?: number;
}

export type DiagnosticsConfig = Required<DiagnosticsOptions>;
/** Distinct series held between two flushes, at most. */
export const MAX_PENDING_SERIES = 256;

type Labels = Readonly<Record<string, string>>;

interface MetricDefinition {
  readonly kind: DiagnosticKind;
  readonly unit: DiagnosticUnit;
  /** Allowed values per label; `scripts`: the names of this World's Lua scripts. */
  readonly labels: Readonly<Record<string, readonly string[] | 'scripts'>>;
}

function counter(
  labels: MetricDefinition['labels'] = {}
): MetricDefinition & { kind: 'counter' } {
  return { kind: 'counter', unit: 'count', labels };
}

function timing(
  labels: MetricDefinition['labels'] = {}
): MetricDefinition & { kind: 'timing' } {
  return { kind: 'timing', unit: 'ms', labels };
}

function gauge(
  unit: DiagnosticUnit,
  labels: MetricDefinition['labels'] = {}
): MetricDefinition & { kind: 'gauge' } {
  return { kind: 'gauge', unit, labels };
}

function failureReasons(): readonly FailureReason[] {
  return [
    'http_error',
    'malformed_response',
    'transport',
    'interrupted',
    'deadline',
    'rescheduled',
    'auth_refused',
    'unreachable',
  ];
}

function parkReasons(): readonly ParkReason[] {
  return ['attempts_exhausted', 'auth_refused', 'unreachable'];
}

function redriveStatuses(): readonly RedriveStatus[] {
  return [
    'redriven',
    'already-redriven',
    'stale',
    'ineligible',
    'conflict',
    'not-found',
  ];
}

function maintenanceTasks(): readonly MaintenanceTask[] {
  return [
    'cleanup',
    'expire',
    'backfill',
    'purge',
    'deleteData',
    'deleteRuns',
    'finishedBackfill',
  ];
}

type NamesOf<K extends DiagnosticKind> = {
  [N in DiagnosticName]: (typeof DIAGNOSTIC_METRICS)[N]['kind'] extends K
    ? N
    : never;
}[DiagnosticName];

/** Where instrumented code records signals. Never throws, never waits. */
export interface Diagnostics {
  count(name: NamesOf<'counter'>, labels?: Labels, value?: number): void;
  time(name: NamesOf<'timing'>, ms: number, labels?: Labels): void;
  gauge(name: NamesOf<'gauge'>, value: number, labels?: Labels): void;
}

/** What `health()` reports about the diagnostics pipeline. */
export interface DiagnosticsState {
  /** Series waiting for the next flush (at most {@link MAX_PENDING_SERIES}). */
  pendingSeries: number;
  /** Signals lost to the series bound since the World was created. */
  dropped: number;
  /** Sink calls that threw or rejected since the World was created. */
  sinkFailures: number;
  /** A sink call has not settled yet. */
  sinkPending: boolean;
}

export interface DiagnosticsRecorder extends Diagnostics {
  state(): DiagnosticsState;
  /** Stops the flush timer and hands what is pending to the sink, unawaited. */
  close(): void;
}

/** Records nothing: the World without a sink. */
export const NO_DIAGNOSTICS: Diagnostics = {
  count() {},
  time() {},
  gauge() {},
};

interface Series {
  name: DiagnosticName;
  labels: Labels;
  value: number;
  count: number;
  max: number;
}

/** A label value from its allowed list, else `other`. */
function allowed(
  values: readonly string[] | 'scripts',
  value: string | undefined
): string {
  if (value === undefined) return 'other';
  const known =
    values === 'scripts' ? scriptNames().has(value) : values.includes(value);
  return known ? value : 'other';
}

/**
 * The opt-in recorder: coalesces signals per series, flushes them to the
 * sink every `flushIntervalMs` on one unref'd timer started by the first
 * signal, and asks `sample` for gauges every `sampleIntervalMs`.
 */
export function createDiagnostics(
  config: DiagnosticsConfig,
  sample: () => Promise<void>,
  maxSeries = MAX_PENDING_SERIES
): DiagnosticsRecorder {
  const pending = new Map<string, Series>();
  let dropped = 0;
  let reportedDropped = 0;
  let sinkFailures = 0;
  let reportedFailures = 0;
  let sinkPending = false;
  let sampling = false;
  let lastSampleAt = Number.NEGATIVE_INFINITY;
  let timer: NodeJS.Timeout | undefined;
  let closed = false;

  function record(
    name: DiagnosticName,
    value: number,
    labels: Labels | undefined
  ): void {
    if (closed || !Number.isFinite(value)) return;
    const definition: MetricDefinition = DIAGNOSTIC_METRICS[name];
    const kept: Record<string, string> = {};
    let key = name;
    for (const [label, values] of Object.entries(definition.labels)) {
      kept[label] = allowed(values, labels?.[label]);
      key += `|${kept[label]}`;
    }
    let series = pending.get(key);
    if (!series) {
      if (pending.size >= maxSeries) {
        dropped++;
        return;
      }
      series = { name, labels: kept, value: 0, count: 0, max: 0 };
      pending.set(key, series);
    }
    if (definition.kind === 'gauge') series.value = value;
    else series.value += value;
    series.count++;
    series.max = Math.max(series.max, value);
    timer ??= startTimer();
  }

  function startTimer(): NodeJS.Timeout {
    const started = setInterval(tick, config.flushIntervalMs);
    started.unref();
    return started;
  }

  function tick(): void {
    if (
      config.sampleIntervalMs > 0 &&
      !sampling &&
      monotonicNow() - lastSampleAt >= config.sampleIntervalMs
    ) {
      sampling = true;
      lastSampleAt = monotonicNow();
      sample()
        .catch(() => {})
        .finally(() => {
          sampling = false;
        });
    }
    flush();
  }

  function flush(): void {
    if (sinkPending) return;
    const batch: DiagnosticSignal[] = [];
    for (const series of pending.values()) {
      const { kind, unit } = DIAGNOSTIC_METRICS[series.name];
      batch.push({
        name: series.name,
        kind,
        unit,
        value: series.value,
        labels: series.labels,
        ...(kind === 'timing' && { count: series.count, max: series.max }),
      });
    }
    pending.clear();
    for (const [name, total, reported] of [
      ['diagnostics.dropped', dropped, reportedDropped],
      ['diagnostics.sink_failures', sinkFailures, reportedFailures],
    ] as const) {
      if (total > reported) {
        batch.push({
          name,
          kind: 'counter',
          unit: 'count',
          value: total - reported,
          labels: {},
        });
      }
    }
    reportedDropped = dropped;
    reportedFailures = sinkFailures;
    if (batch.length === 0) return;
    let result: unknown;
    try {
      result = config.sink(batch);
    } catch {
      sinkFailures++;
      return;
    }
    if (!isThenable(result)) return;
    sinkPending = true;
    Promise.resolve(result).then(
      () => {
        sinkPending = false;
      },
      () => {
        sinkFailures++;
        sinkPending = false;
      }
    );
  }

  return {
    count(name, labels, value = 1) {
      record(name, value, labels);
    },
    time(name, ms, labels) {
      record(name, ms, labels);
    },
    gauge(name, value, labels) {
      record(name, value, labels);
    },
    state() {
      return {
        pendingSeries: pending.size,
        dropped,
        sinkFailures,
        sinkPending,
      };
    },
    close() {
      if (closed) return;
      clearInterval(timer);
      timer = undefined;
      flush();
      closed = true;
      pending.clear();
    },
  };
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { then?: unknown }).then === 'function'
  );
}

// ---------------------------------------------------------------------------
// Redis pressure: INFO and CONFIG, read only.

/**
 * `unknown`: Redis refused or lacks the setting (an ACL without `INFO` or
 * `CONFIG`, a managed provider that hides it). `safe` is `noeviction`.
 */
export type EvictionPolicyStatus = 'safe' | 'unsafe' | 'unknown';

/** What Redis reports about memory, persistence and replication. */
export interface RedisPressure {
  /**
   * `ok`: INFO answered. `denied`: the connection's user may not run INFO
   * (`NOPERM`). `unavailable`: no answer (Redis down or too slow).
   */
  info: 'ok' | 'denied' | 'unavailable';
  usedMemoryBytes?: number;
  /**
   * `maxmemory`. `0` means Redis sets no limit of its own: the host's
   * memory, or the provider's plan, is the limit, and `headroomBytes` is
   * absent.
   */
  maxMemoryBytes?: number;
  headroomBytes?: number;
  evictionPolicy?: string;
  evictionPolicyStatus: EvictionPolicyStatus;
  /** Keys Redis evicted since it started. */
  evictedKeys?: number;
  /** Keys evicted since this process's previous sample: any is data loss. */
  evictedSinceLastSample?: number;
  aofEnabled?: boolean;
  /** The last RDB save or AOF write failed: Redis may refuse writes. */
  persistenceFailing?: boolean;
  /** `primary` or `replica`, as INFO names it; absent when unknown. */
  role?: 'primary' | 'replica';
  connectedReplicas?: number;
  /**
   * The largest lag, in whole seconds, of the replicas this primary lists.
   * Absent with no listed replica or on a replica: read the provider's
   * replication-lag metric instead.
   */
  replicaLagSeconds?: number;
  /** On a replica: whether its link to the primary is up. */
  primaryLinkUp?: boolean;
}

/** The INFO fields this World reads, by section-agnostic name. */
export function parseInfo(text: string): Map<string, string> {
  const fields = new Map<string, string>();
  for (const line of text.split(/\r?\n/)) {
    if (line === '' || line.startsWith('#')) continue;
    const colon = line.indexOf(':');
    if (colon > 0) fields.set(line.slice(0, colon), line.slice(colon + 1));
  }
  return fields;
}

function number(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

/**
 * Classifies one INFO reply (`undefined` when Redis refused it) and the
 * `maxmemory-policy` from CONFIG GET when INFO lacks it. `previousEvicted`
 * is the eviction total of the previous sample, if any.
 */
export function redisPressure(
  info: string | undefined,
  infoError: 'denied' | 'unavailable' | undefined,
  configPolicy: string | undefined,
  previousEvicted?: number
): RedisPressure {
  if (info === undefined) {
    return {
      info: infoError ?? 'unavailable',
      ...(configPolicy !== undefined && { evictionPolicy: configPolicy }),
      evictionPolicyStatus: policyStatus(configPolicy),
    };
  }
  const f = parseInfo(info);
  const used = number(f.get('used_memory'));
  const max = number(f.get('maxmemory'));
  const policy = f.get('maxmemory_policy') ?? configPolicy;
  const evicted = number(f.get('evicted_keys'));
  const aof = f.get('aof_enabled');
  const bgsave = f.get('rdb_last_bgsave_status');
  const aofWrite = f.get('aof_last_write_status');
  const failing =
    bgsave === undefined && aofWrite === undefined
      ? undefined
      : bgsave === 'err' || aofWrite === 'err';
  const rawRole = f.get('role');
  const role =
    rawRole === 'master'
      ? 'primary'
      : rawRole === 'slave'
        ? 'replica'
        : undefined;
  const replicas = number(f.get('connected_slaves'));
  let lag: number | undefined;
  for (const [name, value] of f) {
    if (!/^slave\d+$/.test(name)) continue;
    const seconds = number(/(?:^|,)lag=(-?\d+)/.exec(value)?.[1]);
    if (seconds !== undefined) lag = Math.max(lag ?? 0, seconds);
  }
  const link = f.get('master_link_status');
  return {
    info: 'ok',
    ...(used !== undefined && { usedMemoryBytes: used }),
    ...(max !== undefined && { maxMemoryBytes: max }),
    ...(used !== undefined &&
      max !== undefined &&
      max > 0 && { headroomBytes: Math.max(0, max - used) }),
    ...(policy !== undefined && { evictionPolicy: policy }),
    evictionPolicyStatus: policyStatus(policy),
    ...(evicted !== undefined && { evictedKeys: evicted }),
    ...(evicted !== undefined &&
      previousEvicted !== undefined && {
        evictedSinceLastSample: Math.max(0, evicted - previousEvicted),
      }),
    ...(aof !== undefined && { aofEnabled: aof === '1' }),
    ...(failing !== undefined && { persistenceFailing: failing }),
    ...(role !== undefined && { role }),
    ...(role === 'primary' &&
      replicas !== undefined && { connectedReplicas: replicas }),
    ...(role === 'primary' && lag !== undefined && { replicaLagSeconds: lag }),
    ...(role === 'replica' &&
      link !== undefined && { primaryLinkUp: link === 'up' }),
  };
}

function policyStatus(policy: string | undefined): EvictionPolicyStatus {
  if (policy === undefined || policy === '') return 'unknown';
  return policy === 'noeviction' ? 'safe' : 'unsafe';
}

function refusal(error: unknown): 'denied' | 'unavailable' {
  return error instanceof Error && /^NOPERM\b/.test(error.message)
    ? 'denied'
    : 'unavailable';
}

/**
 * Reads INFO, and `CONFIG GET maxmemory-policy` only when INFO lacks the
 * policy. Never writes, never changes a setting.
 */
async function sampleRedis(
  redis: Redis,
  read: Reader,
  deadline: number,
  previousEvicted: number | undefined
): Promise<RedisPressure> {
  let info: string | undefined;
  let infoError: 'denied' | 'unavailable' | undefined;
  try {
    info = await read(() => redis.info(), deadline);
  } catch (error) {
    infoError = refusal(error);
  }
  let policy: string | undefined;
  if (info === undefined || !/^maxmemory_policy:/m.test(info)) {
    try {
      const reply = (await read(
        () => redis.config('GET', 'maxmemory-policy'),
        deadline
      )) as unknown;
      if (Array.isArray(reply) && typeof reply[1] === 'string') {
        policy = reply[1];
      }
    } catch {
      // Refused (ACL) or disabled (managed providers): unknown.
    }
  }
  return redisPressure(info, infoError, policy, previousEvicted);
}

/** Rejects once `deadline` (monotonic) passes; `work` keeps running. */
async function within<T>(work: Promise<T>, deadline: number): Promise<T> {
  if (!(await settlesBy(work, deadline))) throw new Error('timed out');
  return work;
}

type Reader = <T>(send: () => Promise<T>, deadline: number) => Promise<T>;

/**
 * Sends one read at a time, each bounded by its deadline. While Redis has
 * not answered the previous read, the next is not sent: a client that
 * queues commands through an outage holds one of them, not one per check.
 */
function oneAtATime(): Reader {
  let unanswered: Promise<unknown> | undefined;
  return async (send, deadline) => {
    // Checked without yielding when nothing is unanswered: of checks
    // started together, the first sends and the rest wait on it.
    if (unanswered && !(await settlesBy(unanswered, deadline))) {
      throw new Error('timed out');
    }
    const call = send();
    unanswered = call;
    const clear = () => {
      if (unanswered === call) unanswered = undefined;
    };
    call.then(clear, clear);
    return within(call, deadline);
  };
}

// ---------------------------------------------------------------------------
// Health.

/**
 * Independent conditions: any number can hold at once.
 *
 * - `closed`: `close()` finished. `draining`: `close()` runs.
 * - `disconnected`: the command connection did not answer the snapshot.
 * - `starting`: consumers started but no claim loop finished yet.
 * - `pubsubDegraded`: wakes are not subscribed; polling still claims.
 * - `noTarget`: the last claim loop found nothing this process can
 *   deliver to (no base URL or registered handler, or an unreachable app).
 * - `pollStale`: no claim loop succeeded for `2 × pollIntervalMs + 5 s`.
 * - `renewalStale`: deliveries are active and no renewal succeeded for a
 *   full `visibilityTimeoutMs` of time with a delivery. It holds while
 *   renewals keep failing, also for a lost delivery claimed again.
 */
export interface HealthFlags {
  closed: boolean;
  draining: boolean;
  disconnected: boolean;
  starting: boolean;
  pubsubDegraded: boolean;
  noTarget: boolean;
  pollStale: boolean;
  renewalStale: boolean;
}

/** This process's consumer. Ages are by its monotonic clock, in ms. */
export interface ConsumerHealth {
  activeDeliveries: number;
  workerConcurrency: number;
  /** Since the last claim loop that got an answer from Redis. */
  lastClaimLoopAgeMs?: number;
  /**
   * Since the last lease renewal that succeeded, not counting time
   * without a delivery; renewals run every third of `visibilityTimeoutMs`.
   */
  lastRenewalAgeMs?: number;
  /**
   * The longest-running active delivery. A long delivery whose renewals
   * succeed is healthy: compare with `renewalStale`, not with this.
   */
  oldestDeliveryAgeMs?: number;
  subscribed: boolean;
  /** Failed subscription attempts since consumers started. */
  subscriptionFailures: number;
  /** Since this process's last finished recovery sweep. */
  lastRecoveryAgeMs?: number;
}

/**
 * This World's queue in Redis, from one read-only script. Queue ages use
 * Redis time; maintenance lags use the World clock (`checkedAt`), as the
 * indexes they read are scored by it.
 */
export interface QueueHealth {
  /** Redis `TIME` minus this process's clock, in ms, ± `clockUncertaintyMs`. */
  clockSkewMs: number;
  clockUncertaintyMs: number;
  /**
   * Messages due now that this process's consumers may claim: every
   * deployment's under shared routing, its own deployment's under strict.
   */
  eligible: number;
  /** Due later: delayed sends, retries and paused targets. */
  scheduled: number;
  /** How long the oldest eligible message has been due; `0` when none. */
  oldestEligibleAgeMs: number;
  /** Leased to a delivery (any process). */
  inflight: number;
  /** Leases past expiry that no claim has returned yet. */
  expiredLeases: number;
  parked: number;
  /**
   * Since the oldest parking among the first parked ids (at most 100, by
   * message id); `oldestParkedExact` says whether all were read.
   */
  oldestParkedAgeMs?: number;
  oldestParkedExact: boolean;
  /** Runs whose gate still releases waiting messages. */
  gateDrains: number;
  /** A process holds the shared recovery sweep now. */
  recoverySweeping: boolean;
  /** Finished runs whose waits and hooks are still being released. */
  cleanupBacklog: number;
  /** How late the oldest of each maintenance index is, in ms. */
  cleanupLagMs: number;
  expireLagMs: number;
  purgeLagMs: number;
}

export interface RedisWorldHealth {
  /** By this process's clock. */
  checkedAt: Date;
  /** A restart would not help: not closed, and no stalled loop while Redis answers. */
  live: boolean;
  /**
   * Ready for traffic. A producer needs a working command path; a
   * consumer also needs a target, fresh polling, timely renewals and no
   * drain. Degraded pub/sub alone does not make it unready.
   */
  ready: boolean;
  /** `consumer` once this process's consumers started. */
  role: 'producer' | 'consumer';
  flags: HealthFlags;
  consumer?: ConsumerHealth;
  /** Absent when the command connection did not answer. */
  queue?: QueueHealth;
  redis: RedisPressure;
  /** Present when a diagnostics sink is configured. */
  diagnostics?: DiagnosticsState;
}

/** What the worker reports about itself; times by the monotonic clock. */
export interface ConsumerState {
  started: boolean;
  /** A claim loop finished since start. */
  polled: boolean;
  activeDeliveries: number;
  lastClaimLoopAt?: number;
  lastRenewalAt?: number;
  oldestClaimedAt?: number;
  subscribed: boolean;
  subscriptionFailures: number;
  /** The last claim loop found no deliverable prefix. */
  noTarget: boolean;
}

export interface HealthSources {
  config: RedisWorldConfig;
  redis: Redis;
  keys: Keys;
  /** `undefined` until consumers started. */
  consumer(): ConsumerState | undefined;
  lastRecoveryAt(): number | undefined;
  closing(): 'open' | 'draining' | 'closed';
  diagnostics?: () => DiagnosticsState;
}

/** The longest a health check waits for Redis. */
export const HEALTH_TIMEOUT_MS = 2_000;
/** INFO is read at most this often; checks in between reuse it. */
export const REDIS_SAMPLE_MIN_INTERVAL_MS = 5_000;
/** Parked ids read for the oldest parking. */
const PARKED_SAMPLE = 100;

export interface Health {
  check(): Promise<RedisWorldHealth>;
  /** One check, recorded as gauges. */
  sample(diagnostics: Diagnostics): Promise<void>;
}

export function createHealth(sources: HealthSources): Health {
  const { config, redis, keys } = sources;
  const staleAfter = 2 * config.pollIntervalMs + 5_000;
  let pressure: { at: number; value: Promise<RedisPressure> } | undefined;
  let lastEvicted: number | undefined;
  /** The sample whose evictions were last counted: checks reuse samples. */
  let countedEvictions: RedisPressure | undefined;
  const readQueue = oneAtATime();
  const readRedis = oneAtATime();

  function redisSample(deadline: number): Promise<RedisPressure> {
    const now = monotonicNow();
    if (pressure && now - pressure.at < REDIS_SAMPLE_MIN_INTERVAL_MS) {
      return pressure.value;
    }
    const value = sampleRedis(redis, readRedis, deadline, lastEvicted).then(
      (sampled) => {
        if (sampled.evictedKeys !== undefined) {
          lastEvicted = sampled.evictedKeys;
        }
        return sampled;
      }
    );
    pressure = { at: now, value };
    return value;
  }

  async function queueSnapshot(
    deadline: number,
    callerNow: number
  ): Promise<QueueHealth | undefined> {
    const strict = config.deploymentRouting === 'strict';
    let sentAt = 0;
    try {
      const reply = unwrapReply(
        QUEUE_HEALTH,
        await readQueue(() => {
          sentAt = Date.now();
          return evalScript(
            redis,
            QUEUE_HEALTH,
            [],
            [
              keys.prefix,
              strict ? (config.deploymentId ?? '') : '',
              callerNow,
              PARKED_SAMPLE,
            ]
          );
        }, deadline)
      ).map((v) => (v === null || v === undefined ? '' : String(v)));
      const answeredAt = Date.now();
      const n = (i: number) => Number(reply[i] || '0');
      const redisNow = n(0);
      const oldestEligible = reply[2] ?? '';
      const oldestParked = reply[7] ?? '';
      const lag = (i: number) =>
        reply[i] === '' ? 0 : Math.max(0, callerNow - n(i));
      return {
        clockSkewMs: Math.round(redisNow - (sentAt + answeredAt) / 2),
        clockUncertaintyMs: Math.ceil((answeredAt - sentAt) / 2),
        eligible: n(1),
        scheduled: n(3),
        oldestEligibleAgeMs:
          n(1) > 0 && oldestEligible !== ''
            ? Math.max(0, redisNow - Number(oldestEligible))
            : 0,
        inflight: n(4),
        expiredLeases: n(5),
        parked: n(6),
        ...(oldestParked !== '' && {
          oldestParkedAgeMs: Math.max(0, redisNow - Number(oldestParked)),
        }),
        oldestParkedExact: n(6) <= PARKED_SAMPLE,
        gateDrains: n(8),
        recoverySweeping: reply[9] === '1',
        cleanupBacklog: n(10),
        cleanupLagMs: lag(11),
        expireLagMs: lag(12),
        purgeLagMs: lag(13),
      };
    } catch {
      return undefined;
    }
  }

  async function check(): Promise<RedisWorldHealth> {
    const checkedAt = Date.now();
    const closing = sources.closing();
    const consumer = sources.consumer();
    const flags: HealthFlags = {
      closed: closing === 'closed',
      draining: closing === 'draining',
      disconnected: false,
      starting: consumer !== undefined && !consumer.polled,
      pubsubDegraded: consumer !== undefined && !consumer.subscribed,
      noTarget: consumer?.noTarget ?? false,
      pollStale: false,
      renewalStale: false,
    };
    let queue: QueueHealth | undefined;
    let pressure: RedisPressure = {
      info: 'unavailable',
      evictionPolicyStatus: 'unknown',
    };
    if (!flags.closed) {
      const deadline = monotonicNow() + HEALTH_TIMEOUT_MS;
      [queue, pressure] = await Promise.all([
        queueSnapshot(deadline, checkedAt),
        redisSample(deadline),
      ]);
      flags.disconnected = queue === undefined;
    }
    const now = monotonicNow();
    const age = (at: number | undefined) =>
      at === undefined ? undefined : Math.max(0, Math.round(now - at));
    let consumerHealth: ConsumerHealth | undefined;
    if (consumer) {
      const sinceClaim = age(consumer.lastClaimLoopAt);
      const sinceRenewal = age(consumer.lastRenewalAt);
      flags.pollStale =
        !flags.closed &&
        !flags.draining &&
        consumer.polled &&
        (sinceClaim ?? 0) > staleAfter;
      flags.renewalStale =
        consumer.activeDeliveries > 0 &&
        sinceRenewal !== undefined &&
        sinceRenewal >= config.visibilityTimeoutMs;
      const sinceRecovery = age(sources.lastRecoveryAt());
      const oldest = age(consumer.oldestClaimedAt);
      consumerHealth = {
        activeDeliveries: consumer.activeDeliveries,
        workerConcurrency: config.workerConcurrency,
        ...(sinceClaim !== undefined && { lastClaimLoopAgeMs: sinceClaim }),
        ...(sinceRenewal !== undefined && { lastRenewalAgeMs: sinceRenewal }),
        ...(oldest !== undefined && { oldestDeliveryAgeMs: oldest }),
        subscribed: consumer.subscribed,
        subscriptionFailures: consumer.subscriptionFailures,
        ...(sinceRecovery !== undefined && {
          lastRecoveryAgeMs: sinceRecovery,
        }),
      };
    }
    // A restart helps a wedged loop, not an unreachable Redis.
    const stalled =
      !flags.disconnected && (flags.pollStale || flags.renewalStale);
    const live = !flags.closed && !stalled;
    const commandPath = !flags.closed && !flags.draining && !flags.disconnected;
    const ready =
      consumer === undefined
        ? commandPath
        : commandPath &&
          !flags.starting &&
          !flags.noTarget &&
          !flags.pollStale &&
          !flags.renewalStale;
    const diagnostics = sources.diagnostics?.();
    return {
      checkedAt: new Date(checkedAt),
      live,
      ready,
      role: consumer ? 'consumer' : 'producer',
      flags,
      ...(consumerHealth && { consumer: consumerHealth }),
      ...(queue && { queue }),
      redis: pressure,
      ...(diagnostics && { diagnostics }),
    };
  }

  async function sample(diagnostics: Diagnostics): Promise<void> {
    const health = await check();
    const flag = (value: boolean) => (value ? 1 : 0);
    diagnostics.gauge('health.live', flag(health.live));
    diagnostics.gauge('health.ready', flag(health.ready));
    const { queue, consumer, redis: r } = health;
    if (queue) {
      for (const [state, value] of [
        ['eligible', queue.eligible],
        ['scheduled', queue.scheduled],
        ['inflight', queue.inflight],
        ['expired_leases', queue.expiredLeases],
        ['parked', queue.parked],
      ] as const) {
        diagnostics.gauge('queue.depth', value, { state });
      }
      diagnostics.gauge('queue.oldest_eligible_age', queue.oldestEligibleAgeMs);
      if (queue.oldestParkedAgeMs !== undefined) {
        diagnostics.gauge('queue.oldest_parked_age', queue.oldestParkedAgeMs);
      }
      diagnostics.gauge('maintenance.lag', queue.cleanupLagMs, {
        task: 'cleanup',
      });
      diagnostics.gauge('maintenance.lag', queue.expireLagMs, {
        task: 'expire',
      });
      diagnostics.gauge('maintenance.lag', queue.purgeLagMs, { task: 'purge' });
      diagnostics.gauge('redis.clock_skew', queue.clockSkewMs);
    }
    if (consumer) {
      diagnostics.gauge('queue.active_deliveries', consumer.activeDeliveries);
      if (consumer.oldestDeliveryAgeMs !== undefined) {
        diagnostics.gauge(
          'queue.oldest_delivery_age',
          consumer.oldestDeliveryAgeMs
        );
      }
    }
    if (r.usedMemoryBytes !== undefined) {
      diagnostics.gauge('redis.memory_used', r.usedMemoryBytes);
    }
    if (r.maxMemoryBytes !== undefined) {
      diagnostics.gauge('redis.memory_max', r.maxMemoryBytes);
    }
    if (r.evictedSinceLastSample !== undefined && r !== countedEvictions) {
      countedEvictions = r;
      diagnostics.count(
        'redis.evicted_keys',
        undefined,
        r.evictedSinceLastSample
      );
    }
    if (r.replicaLagSeconds !== undefined) {
      diagnostics.gauge('redis.replica_lag', r.replicaLagSeconds);
    }
    if (r.evictionPolicyStatus !== 'unknown') {
      diagnostics.gauge(
        'redis.eviction_policy_unsafe',
        flag(r.evictionPolicyStatus === 'unsafe')
      );
    }
    if (r.persistenceFailing !== undefined) {
      diagnostics.gauge(
        'redis.persistence_failing',
        flag(r.persistenceFailing)
      );
    }
  }

  return { check, sample };
}
