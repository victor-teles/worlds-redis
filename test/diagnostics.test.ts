import { setTimeout as delay } from 'node:timers/promises';
import {
  QUEUE_AUTH_REFUSED_CODE,
  QUEUE_AUTH_REFUSED_HEADER,
} from '@workflow/utils';
import type { QueuePrefix, ValidQueueName } from '@workflow/world';
import { Redis } from 'ioredis';
import { ulid } from 'ulid';
import { afterEach, describe, expect, inject, it, vi } from 'vitest';
import {
  createDiagnostics,
  DIAGNOSTIC_METRICS,
  type DiagnosticSignal,
  MAX_PENDING_SERIES,
  REDIS_SAMPLE_MIN_INTERVAL_MS,
  redisPressure,
} from '../src/diagnostics.js';
import type { RedisWorld, RedisWorldOptions } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import {
  QUEUE_ACK,
  QUEUE_CLAIM,
  QUEUE_EXTEND,
  QUEUE_HEALTH,
} from '../src/lua/queue.js';
import {
  evalScript,
  luaScript,
  observeScripts,
  scriptNames,
} from '../src/redis.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';
import { held, PREFIX, QUEUE, until } from './queue-helpers.js';

/** A synthetic secret: it must never reach a signal. */
const SENTINEL = 'SENTINEL_sk_test_0000';

/** Collects every batch a sink receives. */
function collector() {
  const batches: DiagnosticSignal[][] = [];
  const signals = () => batches.flat();
  return {
    batches,
    signals,
    sink: (batch: readonly DiagnosticSignal[]) => {
      batches.push([...batch]);
    },
    /** Sum of a counter's increments, optionally for one label value set. */
    total(name: DiagnosticSignal['name'], labels: Record<string, string> = {}) {
      return signals()
        .filter(
          (s) =>
            s.name === name &&
            Object.entries(labels).every(([k, v]) => s.labels[k] === v)
        )
        .reduce((sum, s) => sum + s.value, 0);
    },
  };
}

const flags = (overrides: Record<string, boolean> = {}) => ({
  closed: false,
  draining: false,
  disconnected: false,
  starting: false,
  pubsubDegraded: false,
  noTarget: false,
  pollStale: false,
  renewalStale: false,
  ...overrides,
});

describe('diagnostics recorder', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  const config = (sink: (batch: readonly DiagnosticSignal[]) => unknown) => ({
    sink,
    flushIntervalMs: 100,
    sampleIntervalMs: 0,
  });

  it('coalesces signals per series and flushes on one timer', () => {
    vi.useFakeTimers();
    const sink = collector();
    const recorder = createDiagnostics(config(sink.sink), async () => {});
    expect(vi.getTimerCount()).toBe(0);
    recorder.count('queue.retries', { reason: 'http_error' });
    recorder.count('queue.retries', { reason: 'http_error' });
    recorder.time('queue.delivery_time', 4);
    recorder.time('queue.delivery_time', 10);
    recorder.gauge('queue.depth', 3, { state: 'eligible' });
    recorder.gauge('queue.depth', 1, { state: 'eligible' });
    expect(vi.getTimerCount()).toBe(1);
    vi.advanceTimersByTime(100);
    expect(sink.batches).toHaveLength(1);
    expect(sink.batches[0]).toEqual(
      expect.arrayContaining([
        {
          name: 'queue.retries',
          kind: 'counter',
          unit: 'count',
          value: 2,
          labels: { reason: 'http_error' },
        },
        {
          name: 'queue.delivery_time',
          kind: 'timing',
          unit: 'ms',
          value: 14,
          count: 2,
          max: 10,
          labels: {},
        },
        {
          name: 'queue.depth',
          kind: 'gauge',
          unit: 'count',
          value: 1,
          labels: { state: 'eligible' },
        },
      ])
    );
    // Nothing new: no empty batch.
    vi.advanceTimersByTime(500);
    expect(sink.batches).toHaveLength(1);
    recorder.close();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('reports a label value outside its allowlist as other, and drops unknown labels', () => {
    vi.useFakeTimers();
    const sink = collector();
    const recorder = createDiagnostics(config(sink.sink), async () => {});
    for (let i = 0; i < 10_000; i++) {
      const id = `${SENTINEL}_${ulid()}`;
      recorder.count('queue.retries', { reason: id, runId: id, messageId: id });
      recorder.count('redis.script_calls', { script: id, result: id });
    }
    expect(recorder.state().pendingSeries).toBe(2);
    vi.advanceTimersByTime(100);
    const text = JSON.stringify(sink.batches);
    expect(text).not.toContain('SENTINEL');
    expect(sink.batches[0]).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: 'queue.retries',
          value: 10_000,
          labels: { reason: 'other' },
        }),
        expect.objectContaining({
          name: 'redis.script_calls',
          value: 10_000,
          labels: { script: 'other', result: 'other' },
        }),
      ])
    );
    recorder.close();
  });

  it('bounds pending series and counts what it drops', () => {
    vi.useFakeTimers();
    const sink = collector();
    const recorder = createDiagnostics(config(sink.sink), async () => {}, 3);
    for (const reason of [
      'http_error',
      'transport',
      'deadline',
      'interrupted',
    ]) {
      recorder.count('queue.retries', { reason });
    }
    recorder.count('queue.claimed');
    expect(recorder.state()).toMatchObject({ pendingSeries: 3, dropped: 2 });
    vi.advanceTimersByTime(100);
    expect(sink.total('diagnostics.dropped')).toBe(2);
    expect(
      sink.batches[0]!.filter((s) => s.name === 'queue.retries')
    ).toHaveLength(3);
    recorder.close();
  });

  it('survives a sink that throws and counts the failure', () => {
    vi.useFakeTimers();
    let calls = 0;
    const seen: DiagnosticSignal[][] = [];
    const recorder = createDiagnostics(
      config((batch) => {
        calls++;
        seen.push([...batch]);
        if (calls === 1) throw new Error(`sink down ${SENTINEL}`);
      }),
      async () => {}
    );
    recorder.count('queue.claimed');
    vi.advanceTimersByTime(100);
    recorder.count('queue.claimed');
    vi.advanceTimersByTime(100);
    expect(calls).toBe(2);
    expect(recorder.state().sinkFailures).toBe(1);
    expect(seen[1]).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: 'diagnostics.sink_failures',
          value: 1,
        }),
      ])
    );
    recorder.close();
  });

  it('sends nothing more while a sink call is pending, and stays bounded', () => {
    vi.useFakeTimers();
    let calls = 0;
    const recorder = createDiagnostics(
      config(() => {
        calls++;
        return new Promise(() => {});
      }),
      async () => {}
    );
    recorder.count('queue.claimed');
    vi.advanceTimersByTime(100);
    for (let round = 0; round < 50; round++) {
      for (const reason of Object.values(
        DIAGNOSTIC_METRICS['queue.retries'].labels
      )[0] as readonly string[]) {
        recorder.count('queue.retries', { reason });
      }
      vi.advanceTimersByTime(100);
    }
    expect(calls).toBe(1);
    expect(recorder.state()).toMatchObject({ sinkPending: true, dropped: 0 });
    expect(recorder.state().pendingSeries).toBe(8);
    recorder.close();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('samples at most once per interval and never overlaps samples', async () => {
    vi.useFakeTimers();
    let samples = 0;
    let finish: () => void = () => {};
    const recorder = createDiagnostics(
      { sink: () => {}, flushIntervalMs: 100, sampleIntervalMs: 250 },
      () => {
        samples++;
        return new Promise<void>((resolve) => {
          finish = resolve;
        });
      }
    );
    recorder.count('queue.claimed');
    vi.advanceTimersByTime(100);
    expect(samples).toBe(1);
    // Still running at the next due time: not started again.
    vi.advanceTimersByTime(300);
    expect(samples).toBe(1);
    finish();
    await vi.advanceTimersByTimeAsync(100);
    expect(samples).toBe(2);
    recorder.close();
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('Redis pressure from INFO', () => {
  const info = (lines: string[]) => `# Section\r\n${lines.join('\r\n')}\r\n`;

  it('reports a refused INFO and CONFIG as unknown, not as an error', () => {
    expect(redisPressure(undefined, 'denied', undefined)).toEqual({
      info: 'denied',
      evictionPolicyStatus: 'unknown',
    });
    // A CONFIG answer alone still classifies the policy.
    expect(redisPressure(undefined, 'unavailable', 'allkeys-lru')).toEqual({
      info: 'unavailable',
      evictionPolicy: 'allkeys-lru',
      evictionPolicyStatus: 'unsafe',
    });
  });

  it('classifies the eviction policy independently of the other fields', () => {
    const of = (policy: string) =>
      redisPressure(info([`maxmemory_policy:${policy}`]), undefined, undefined)
        .evictionPolicyStatus;
    expect(of('noeviction')).toBe('safe');
    expect(of('allkeys-lru')).toBe('unsafe');
    expect(of('volatile-ttl')).toBe('unsafe');
    // INFO without the field: CONFIG GET decides, else unknown.
    expect(
      redisPressure(info(['used_memory:1']), undefined, 'volatile-lru')
    ).toMatchObject({
      evictionPolicy: 'volatile-lru',
      evictionPolicyStatus: 'unsafe',
    });
    expect(
      redisPressure(info(['used_memory:1']), undefined, undefined)
        .evictionPolicyStatus
    ).toBe('unknown');
  });

  it('reads headroom only under a maxmemory limit', () => {
    expect(
      redisPressure(
        info(['used_memory:600', 'maxmemory:1000']),
        undefined,
        undefined
      )
    ).toMatchObject({
      usedMemoryBytes: 600,
      maxMemoryBytes: 1000,
      headroomBytes: 400,
    });
    const unlimited = redisPressure(
      info(['used_memory:600', 'maxmemory:0']),
      undefined,
      undefined
    );
    expect(unlimited.maxMemoryBytes).toBe(0);
    expect(unlimited).not.toHaveProperty('headroomBytes');
  });

  it('reports active evictions since the previous sample', () => {
    const now = redisPressure(
      info(['evicted_keys:10']),
      undefined,
      undefined,
      4
    );
    expect(now).toMatchObject({ evictedKeys: 10, evictedSinceLastSample: 6 });
    const first = redisPressure(
      info(['evicted_keys:10']),
      undefined,
      undefined
    );
    expect(first).not.toHaveProperty('evictedSinceLastSample');
  });

  it('reports replica lag only when a replica lists it', () => {
    const alone = redisPressure(
      info(['role:master', 'connected_slaves:0']),
      undefined,
      undefined
    );
    expect(alone).toMatchObject({ role: 'primary', connectedReplicas: 0 });
    expect(alone).not.toHaveProperty('replicaLagSeconds');
    expect(
      redisPressure(
        info([
          'role:master',
          'connected_slaves:2',
          'slave0:ip=10.0.0.2,port=6379,state=online,offset=10,lag=0',
          'slave1:ip=10.0.0.3,port=6379,state=online,offset=8,lag=7',
        ]),
        undefined,
        undefined
      )
    ).toMatchObject({ connectedReplicas: 2, replicaLagSeconds: 7 });
    const replica = redisPressure(
      info(['role:slave', 'master_link_status:down']),
      undefined,
      undefined
    );
    expect(replica).toMatchObject({ role: 'replica', primaryLinkUp: false });
    expect(replica).not.toHaveProperty('replicaLagSeconds');
  });

  it('reports failing persistence', () => {
    expect(
      redisPressure(
        info([
          'aof_enabled:1',
          'rdb_last_bgsave_status:ok',
          'aof_last_write_status:err',
        ]),
        undefined,
        undefined
      )
    ).toMatchObject({ aofEnabled: true, persistenceFailing: true });
    expect(
      redisPressure(
        info(['aof_enabled:0', 'rdb_last_bgsave_status:ok']),
        undefined,
        undefined
      )
    ).toMatchObject({ aofEnabled: false, persistenceFailing: false });
  });
});

describe('script observation', () => {
  it('counts a NOSCRIPT resend as one call', async () => {
    const redis = createTestRedis();
    const calls: [string, boolean, boolean][] = [];
    const stop = observeScripts(redis, (name, ms, ok, reloaded) => {
      expect(ms).toBeGreaterThanOrEqual(0);
      calls.push([name, ok, reloaded]);
    });
    try {
      // The same name, a source no server has loaded.
      const fresh = luaScript(
        QUEUE_HEALTH.name,
        `-- ${ulid()}`,
        "return redis.call('TIME')[1]"
      );
      await evalScript(redis, fresh, [], []);
      await evalScript(redis, fresh, [], []);
      expect(calls).toEqual([
        ['queue_health', true, true],
        ['queue_health', true, false],
      ]);
      stop();
      await evalScript(redis, fresh, [], []);
      expect(calls).toHaveLength(2);
      expect(scriptNames().has('queue_health')).toBe(true);
    } finally {
      stop();
      redis.disconnect();
    }
  });
});

describe('world health and signals', () => {
  const open: RedisWorld[] = [];
  const make = (options: RedisWorldOptions = {}) => {
    const world = createTestWorld({
      pollIntervalMs: 50,
      recoveryIntervalMs: 0,
      ...options,
    });
    open.push(world);
    return world;
  };
  afterEach(async () => {
    vi.restoreAllMocks();
    await Promise.all(open.splice(0).map((world) => world.close()));
  });

  /** Acknowledges every delivery. */
  const acknowledge = (world: RedisWorld, prefix: QueuePrefix = PREFIX) => {
    const delivered: string[] = [];
    world.registerHandler(
      prefix,
      world.createQueueHandler(prefix, async (_message, meta) => {
        delivered.push(meta.messageId);
      })
    );
    return delivered;
  };

  it('answers for an absent prefix without starting consumers', async () => {
    const world = make();
    const health = await world.health();
    expect(health).toMatchObject({
      live: true,
      ready: true,
      role: 'producer',
      flags: flags(),
      queue: {
        eligible: 0,
        scheduled: 0,
        oldestEligibleAgeMs: 0,
        inflight: 0,
        expiredLeases: 0,
        parked: 0,
        oldestParkedExact: true,
        gateDrains: 0,
        recoverySweeping: false,
        cleanupBacklog: 0,
      },
      redis: { info: 'ok', role: 'primary' },
    });
    expect(health.queue).not.toHaveProperty('oldestParkedAgeMs');
    expect(health).not.toHaveProperty('consumer');
    expect(health).not.toHaveProperty('diagnostics');
  });

  it('ages a stale eligible message and gives future-only work zero age', async () => {
    const producer = make({ skipWorkers: true });
    await producer.queue(QUEUE, { runId: newRunId() }, { delaySeconds: 3600 });
    const future = await producer.health();
    expect(future.queue).toMatchObject({
      eligible: 0,
      scheduled: 1,
      oldestEligibleAgeMs: 0,
    });
    await producer.queue(QUEUE, { runId: newRunId() });
    await delay(120);
    const stale = await producer.health();
    expect(stale).toMatchObject({ ready: true, role: 'producer' });
    expect(stale.queue).toMatchObject({ eligible: 1, scheduled: 1 });
    expect(stale.queue!.oldestEligibleAgeMs).toBeGreaterThanOrEqual(100);
  });

  it('counts only its own deployment as eligible under strict routing', async () => {
    const keyPrefix = uniquePrefix('health');
    const deploymentId = `dpl_${ulid().toLowerCase()}`;
    const producer = make({
      keyPrefix,
      skipWorkers: true,
      deploymentId: 'dpl_other',
      deploymentRouting: 'strict',
    });
    await producer.queue(
      QUEUE,
      { runId: newRunId() },
      { deploymentId: 'dpl_other' }
    );
    const mine = make({
      keyPrefix,
      skipWorkers: true,
      deploymentId,
      deploymentRouting: 'strict',
    });
    expect((await mine.health()).queue).toMatchObject({ eligible: 0 });
    expect((await producer.health()).queue).toMatchObject({ eligible: 1 });
  });

  it('keeps pub/sub degradation and a missing target as separate flags', async () => {
    vi.spyOn(Redis.prototype, 'subscribe').mockRejectedValue(
      new Error('subscribe refused')
    );
    const world = make();
    await world.start();
    const blocked = await until(
      () => world.health(),
      (h) => !h.flags.starting && (h.consumer?.subscriptionFailures ?? 0) > 0
    );
    expect(blocked).toMatchObject({
      live: true,
      ready: false,
      role: 'consumer',
      flags: flags({ pubsubDegraded: true, noTarget: true }),
      consumer: { subscribed: false, activeDeliveries: 0 },
    });
    // A target arrives: degraded pub/sub alone leaves the process ready.
    const delivered = acknowledge(world);
    const ready = await until(
      () => world.health(),
      (h) => !h.flags.noTarget
    );
    expect(ready).toMatchObject({
      live: true,
      ready: true,
      flags: flags({ pubsubDegraded: true }),
    });
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => delivered.length,
      (n) => n === 1
    );
  });

  it('counts one lease loss for one invalidated lease', async () => {
    const sink = collector();
    const keyPrefix = uniquePrefix('health');
    const world = make({
      keyPrefix,
      visibilityTimeoutMs: 600,
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    const first = held();
    let deliveries = 0;
    const handler = world.createQueueHandler(PREFIX, async () => {
      deliveries++;
      // The first delivery ignores cancellation and runs on.
      if (deliveries === 1) await first.released;
    });
    world.registerHandler(PREFIX, handler);
    await world.start();
    const { messageId } = await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries,
      (n) => n === 1
    );
    const busy = await world.health();
    expect(busy.consumer!.activeDeliveries).toBe(1);
    expect(busy.flags.renewalStale).toBe(false);
    // The lease lapses in Redis; a claim takes the message again.
    const redis = createTestRedis();
    try {
      await redis.zadd(
        createKeys(keyPrefix).queueInflight(),
        'XX',
        0,
        messageId!
      );
    } finally {
      redis.disconnect();
    }
    await until(
      () => deliveries,
      (n) => n === 2
    );
    await until(
      () => sink.total('queue.lease_losses'),
      (n) => n >= 1
    );
    // Several renewals later, and through a shutdown that gives back the
    // still-running first delivery: still one. close() flushes the rest.
    await delay(700);
    await world.close();
    first.release();
    expect(sink.total('queue.lease_losses')).toBe(1);
    expect(sink.total('queue.lease_losses', { cause: 'lost' })).toBe(1);
  });

  it('counts a lease once when its renewal and its settle both report it lost', async () => {
    const sink = collector();
    const keyPrefix = uniquePrefix('health');
    const world = make({
      keyPrefix,
      visibilityTimeoutMs: 3_000,
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    // Hold the first renewal and the first ack before they are sent.
    const waiting: Partial<Record<'extend' | 'ack', () => void>> = {};
    const original = Redis.prototype.evalsha;
    vi.spyOn(Redis.prototype, 'evalsha').mockImplementation(function (
      this: Redis,
      ...args: Parameters<Redis['evalsha']>
    ) {
      const name =
        args[0] === QUEUE_EXTEND.sha
          ? 'extend'
          : args[0] === QUEUE_ACK.sha
            ? 'ack'
            : undefined;
      if (name && !(name in waiting)) {
        return new Promise((resolve, reject) => {
          waiting[name] = () => {
            original.apply(this, args).then(resolve, reject);
          };
        });
      }
      return original.apply(this, args);
    } as Redis['evalsha']);
    const hold = held();
    world.registerHandler(
      PREFIX,
      world.createQueueHandler(PREFIX, async () => {
        await hold.released;
      })
    );
    await world.start();
    const { messageId } = await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => waiting.extend !== undefined,
      (v) => v
    );
    // Another claim holds the message now.
    const redis = createTestRedis();
    try {
      await redis.hset(
        createKeys(keyPrefix).queueMessage(messageId!),
        'lease',
        'stolen'
      );
    } finally {
      redis.disconnect();
    }
    hold.release();
    await until(
      () => waiting.ack !== undefined,
      (v) => v
    );
    // The renewal answers lost first; the ack, still in its settle, then
    // answers lost for the same claim.
    waiting.extend!();
    await until(
      () => sink.total('queue.lease_losses'),
      (n) => n >= 1
    );
    waiting.ack!();
    await delay(200);
    await world.close();
    expect(sink.total('queue.lease_losses')).toBe(1);
    expect(sink.total('queue.lease_losses', { cause: 'lost' })).toBe(1);
  });

  it('tells a long delivery with timely renewals from stale renewals', async () => {
    const sink = collector();
    const world = make({
      visibilityTimeoutMs: 600,
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    const hold = held();
    let started = 0;
    world.registerHandler(
      PREFIX,
      world.createQueueHandler(PREFIX, async () => {
        started++;
        await hold.released;
      })
    );
    await world.start();
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => started,
      (n) => n === 1
    );
    await delay(900);
    const long = await world.health();
    expect(long).toMatchObject({
      live: true,
      ready: true,
      flags: flags(),
    });
    expect(long.consumer!.oldestDeliveryAgeMs).toBeGreaterThanOrEqual(900);
    expect(long.consumer!.lastRenewalAgeMs).toBeLessThan(600);
    expect(sink.total('queue.lease_losses')).toBe(0);
    // Renewals now fail while the delivery runs on.
    const original = Redis.prototype.evalsha;
    vi.spyOn(Redis.prototype, 'evalsha').mockImplementation(function (
      this: Redis,
      ...args: Parameters<Redis['evalsha']>
    ) {
      if (args[0] === QUEUE_EXTEND.sha) {
        return Promise.reject(new Error('renewal refused'));
      }
      return original.apply(this, args);
    } as Redis['evalsha']);
    const stale = await until(
      () => world.health(),
      (h) => h.flags.renewalStale,
      3_000
    );
    expect(stale).toMatchObject({
      live: false,
      ready: false,
      flags: flags({ renewalStale: true }),
    });
    expect(sink.total('queue.renewal_failures')).toBeGreaterThan(0);
    hold.release();
  });

  it('stays stale while renewals keep failing, across a lost delivery claimed again', async () => {
    // Renewals run every 300 ms.
    const world = make({ visibilityTimeoutMs: 900 });
    const hold = held();
    let started = 0;
    world.registerHandler(
      PREFIX,
      world.createQueueHandler(PREFIX, async () => {
        started++;
        await hold.released;
      })
    );
    await world.start();
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => started,
      (n) => n === 1
    );
    // Renewals fail from now on, and no claim succeeds until allowed.
    let claimsRefused = true;
    const evalsha = Redis.prototype.evalsha;
    vi.spyOn(Redis.prototype, 'evalsha').mockImplementation(function (
      this: Redis,
      ...args: Parameters<Redis['evalsha']>
    ) {
      if (args[0] === QUEUE_EXTEND.sha) {
        return Promise.reject(new Error('renewal refused'));
      }
      return evalsha.apply(this, args);
    } as Redis['evalsha']);
    const buffered = Redis.prototype as unknown as {
      evalshaBuffer: Redis['evalsha'];
    };
    const evalshaBuffer = buffered.evalshaBuffer;
    vi.spyOn(buffered, 'evalshaBuffer').mockImplementation(function (
      this: Redis,
      ...args: Parameters<Redis['evalsha']>
    ) {
      if (claimsRefused && args[0] === QUEUE_CLAIM.sha) {
        return Promise.reject(new Error('claim refused'));
      }
      return evalshaBuffer.apply(this, args);
    } as Redis['evalsha']);
    vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.spyOn(console, 'warn').mockImplementation(() => {});

    // The lease lapses unrenewed and its delivery is dropped.
    await until(
      () => world.health(),
      (h) => h.consumer!.activeDeliveries === 0,
      5_000
    );
    // Longer than one renewal interval with nothing to renew.
    await delay(450);
    claimsRefused = false;
    await until(
      () => started,
      (n) => n === 2
    );
    expect(await world.health()).toMatchObject({
      live: false,
      ready: false,
      flags: flags({ renewalStale: true }),
      consumer: { activeDeliveries: 1 },
    });
    hold.release();
  });

  it('reports a claim loop that stopped while Redis answers', async () => {
    const world = make();
    acknowledge(world);
    await world.start();
    await until(
      () => world.health(),
      (h) => h.ready
    );
    // Claims run through ioredis's untyped Buffer-reply script command.
    const scripts = Redis.prototype as unknown as {
      evalshaBuffer(...args: unknown[]): Promise<unknown>;
    };
    vi.spyOn(scripts, 'evalshaBuffer').mockRejectedValue(
      new Error('claim refused')
    );
    const stalled = await until(
      () => world.health(),
      (h) => h.flags.pollStale,
      8_000
    );
    expect(stalled).toMatchObject({
      live: false,
      ready: false,
      flags: flags({ pollStale: true }),
    });
    expect(stalled.consumer!.lastClaimLoopAgeMs).toBeGreaterThan(5_000);
  });

  it('counts one park and one redrive for one parked generation', async () => {
    const sink = collector();
    const keyPrefix = uniquePrefix('health');
    const producer = make({ keyPrefix, skipWorkers: true });
    const runId = newRunId();
    const { messageId } = await producer.queue(QUEUE, { runId });
    // One failure away from its attempt budget; its run is active, so it
    // may be redriven.
    const redis = createTestRedis();
    try {
      await redis.hset(createKeys(keyPrefix).run(runId), 'status', 'running');
      await redis.hset(
        createKeys(keyPrefix).queueMessage(messageId!),
        'deliveries',
        '300'
      );
    } finally {
      redis.disconnect();
    }
    const world = make({
      keyPrefix,
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    let fail = true;
    const ack = world.createQueueHandler(PREFIX, async () => {});
    world.registerHandler(PREFIX, async (request) =>
      fail ? new Response('nope', { status: 500 }) : ack(request)
    );
    await world.start();
    const page = await until(
      () => world.listParkedMessages(),
      (p) => p.messages.length === 1
    );
    const parked = await world.health();
    expect(parked.queue).toMatchObject({ parked: 1, oldestParkedExact: true });
    expect(parked.queue!.oldestParkedAgeMs).toBeGreaterThanOrEqual(0);
    fail = false;
    const { generation } = page.messages[0]!;
    expect(
      await world.redriveParkedMessage({ messageId: messageId!, generation })
    ).toEqual({ status: 'redriven' });
    expect(
      await world.redriveParkedMessage({ messageId: messageId!, generation })
    ).toEqual({ status: 'already-redriven' });
    await until(
      async () => (await world.health()).queue?.parked,
      (n) => n === 0
    );
    await until(
      () => sink.total('queue.redrives'),
      (n) => n === 2
    );
    await delay(100);
    expect(sink.total('queue.parks')).toBe(1);
    expect(sink.total('queue.parks', { reason: 'attempts_exhausted' })).toBe(1);
    expect(sink.total('queue.redrives', { status: 'redriven' })).toBe(1);
    expect(sink.total('queue.redrives', { status: 'already-redriven' })).toBe(
      1
    );
  });

  it('records an auth refusal as a retry and a target pause', async () => {
    const sink = collector();
    const world = make({
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    let refused = 0;
    world.registerHandler(PREFIX, async () => {
      refused++;
      return Response.json(
        { code: QUEUE_AUTH_REFUSED_CODE },
        { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
      );
    });
    await world.start();
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => sink.total('queue.target_pauses'),
      (n) => n >= 1
    );
    await delay(100);
    expect(refused).toBe(1);
    expect(sink.total('queue.retries', { reason: 'auth_refused' })).toBe(1);
    expect(sink.total('queue.target_pauses', { reason: 'auth_refused' })).toBe(
      1
    );
    // The paused message waits: due later, not eligible now.
    expect((await world.health()).queue).toMatchObject({
      eligible: 0,
      scheduled: 1,
      oldestEligibleAgeMs: 0,
    });
  });

  it('reports draining, then closed, and counts a delivery cut by the drain', async () => {
    const sink = collector();
    const world = make({
      drainTimeoutMs: 300,
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 0,
      },
    });
    const hold = held();
    let started = 0;
    world.registerHandler(
      PREFIX,
      world.createQueueHandler(PREFIX, async () => {
        started++;
        await hold.released;
      })
    );
    await world.start();
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => started,
      (n) => n === 1
    );
    const closing = world.close();
    const draining = await world.health();
    expect(draining).toMatchObject({
      live: true,
      ready: false,
      flags: { draining: true, closed: false },
    });
    await closing;
    hold.release();
    const closed = await world.health();
    expect(closed).toMatchObject({
      live: false,
      ready: false,
      flags: { closed: true, draining: false },
    });
    expect(closed).not.toHaveProperty('queue');
    expect(sink.total('queue.drain_timeouts')).toBe(1);
  });

  it('keeps delivering while the sink throws or never settles', async () => {
    for (const sink of [
      () => {
        throw new Error(SENTINEL);
      },
      () => new Promise(() => {}),
    ]) {
      const world = make({
        diagnostics: { sink, flushIntervalMs: 10, sampleIntervalMs: 20 },
      });
      const delivered = acknowledge(world);
      await world.start();
      const startedAt = Date.now();
      await Promise.all(
        Array.from({ length: 20 }, () =>
          world.queue(QUEUE, { runId: newRunId() })
        )
      );
      await until(
        () => delivered.length,
        (n) => n === 20,
        5_000
      );
      expect(Date.now() - startedAt).toBeLessThan(5_000);
      await delay(100);
      const state = (await world.health()).diagnostics!;
      expect(state.pendingSeries).toBeLessThanOrEqual(MAX_PENDING_SERIES);
      expect(state.dropped).toBe(0);
      expect(state.sinkFailures > 0 || state.sinkPending).toBe(true);
    }
  });

  it('never puts ids, names, payloads or error text in a signal', async () => {
    const sink = collector();
    const world = make({
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 50,
      },
    });
    const prefix = `__wkf_workflow_` as QueuePrefix;
    let n = 0;
    world.registerHandler(
      prefix,
      world.createQueueHandler(prefix, async () => {
        n++;
        if (n % 2 === 0) throw new Error(`handler failed ${SENTINEL}`);
      })
    );
    await world.start();
    await Promise.all(
      Array.from({ length: 40 }, (_, i) => {
        // A payload field the queue carries but never reads.
        const body = { runId: `wrun_${SENTINEL}_${ulid()}`, secret: SENTINEL };
        return world.queue(
          `__wkf_workflow_${SENTINEL}_${i}` as ValidQueueName,
          body,
          {
            idempotencyKey: `${SENTINEL}_${ulid()}`,
            headers: { 'x-secret': SENTINEL },
          }
        );
      })
    );
    await until(
      () => n,
      (count) => count === 40,
      5_000
    );
    await until(
      () => sink.total('queue.retries', { reason: 'http_error' }),
      (count) => count === 20
    );
    await until(
      () => sink.signals().some((s) => s.name === 'queue.depth'),
      (v) => v
    );
    const text = JSON.stringify(sink.batches);
    expect(text).not.toContain('SENTINEL');
    expect(text).not.toContain('wrun_');
    expect(text).not.toContain('msg_');
    // Every label value comes from its allowlist.
    for (const signal of sink.signals()) {
      const definition = DIAGNOSTIC_METRICS[signal.name];
      expect(signal.kind).toBe(definition.kind);
      expect(signal.unit).toBe(definition.unit);
      for (const [label, value] of Object.entries(signal.labels)) {
        const values = (definition.labels as Record<string, unknown>)[label];
        const list = values === 'scripts' ? [...scriptNames()] : values;
        expect([...(list as string[]), 'other']).toContain(value);
      }
    }
    const series = new Set(
      sink.signals().map((s) => `${s.name}${JSON.stringify(s.labels)}`)
    );
    expect(series.size).toBeLessThanOrEqual(MAX_PENDING_SERIES);
    expect(
      sink.total('redis.script_calls', { script: 'queue_claim' })
    ).toBeGreaterThan(0);
  });

  it('reports a Redis that stopped answering as disconnected, and queues one read however many checks wait', async () => {
    // The World uses a caller's connection as it is only when that
    // connection never resends commands.
    const client = new Redis(inject('redisUrl'), {
      lazyConnect: true,
      autoResendUnfulfilledCommands: false,
    });
    try {
      const world = make({ redis: client });
      await client.ping();
      const scripts = vi.spyOn(client, 'evalsha');
      const infos = vi.spyOn(client, 'info');
      // Commands still go out; their replies stay unread.
      client.stream.pause();
      const checks = await Promise.all([
        world.health(),
        world.health(),
        world.health(),
      ]);
      for (const health of checks) {
        expect(health).toMatchObject({
          live: true,
          ready: false,
          flags: flags({ disconnected: true }),
          redis: { info: 'unavailable', evictionPolicyStatus: 'unknown' },
        });
        expect(health).not.toHaveProperty('queue');
      }
      const snapshots = () =>
        scripts.mock.calls.filter(([sha]) => sha === QUEUE_HEALTH.sha).length;
      expect(snapshots()).toBe(1);
      expect(infos).toHaveBeenCalledTimes(1);

      client.stream.resume();
      const back = await world.health();
      expect(back.flags.disconnected).toBe(false);
      expect(back.queue).toBeDefined();
      expect(snapshots()).toBe(2);
    } finally {
      client.disconnect();
    }
  });

  it('reports Redis INFO it may not read as unknown and stays ready', async () => {
    const world = make();
    // Connected first: ioredis's own ready check runs INFO.
    expect((await world.health()).redis.info).toBe('ok');
    await delay(REDIS_SAMPLE_MIN_INTERVAL_MS);
    vi.spyOn(Redis.prototype, 'info').mockRejectedValue(
      new Error(
        "NOPERM User default has no permissions to run the 'info' command"
      )
    );
    vi.spyOn(Redis.prototype, 'config').mockRejectedValue(
      new Error(
        "NOPERM User default has no permissions to run the 'config|get' command"
      )
    );
    const health = await world.health();
    expect(health).toMatchObject({
      live: true,
      ready: true,
      redis: { info: 'denied', evictionPolicyStatus: 'unknown' },
    });
    expect(health.redis).not.toHaveProperty('usedMemoryBytes');
  });

  it('counts evictions once per INFO sample, however often it samples', async () => {
    const sink = collector();
    const world = make({
      diagnostics: {
        sink: sink.sink,
        flushIntervalMs: 20,
        sampleIntervalMs: 20,
      },
    });
    // Connected, and the first INFO read: later checks reuse it for 5 s.
    const first = await world.health();
    const evicted = first.redis.evictedKeys!;
    vi.spyOn(Redis.prototype, 'info').mockResolvedValue(
      `# Stats\r\nevicted_keys:${evicted + 6}\r\n`
    );
    await delay(REDIS_SAMPLE_MIN_INTERVAL_MS + 500);
    expect((await world.health()).redis).toMatchObject({
      evictedKeys: evicted + 6,
      evictedSinceLastSample: 6,
    });
    expect(sink.total('redis.evicted_keys')).toBe(6);
  });

  it('estimates the clock skew between this process and Redis', async () => {
    const world = make();
    const aligned = await world.health();
    expect(Math.abs(aligned.queue!.clockSkewMs)).toBeLessThanOrEqual(
      aligned.queue!.clockUncertaintyMs + 50
    );
    const now = Date.now.bind(Date);
    vi.spyOn(Date, 'now').mockImplementation(() => now() - 60_000);
    const behind = await world.health();
    expect(behind.queue!.clockSkewMs).toBeGreaterThan(60_000 - 100);
    expect(behind.queue!.clockSkewMs).toBeLessThan(60_000 + 100);
  });

  it('matches the disposable Redis and changes no server state', async () => {
    const keyPrefix = uniquePrefix('health');
    const world = make({ keyPrefix });
    const raw = createTestRedis();
    const monitor = await raw.duplicate().monitor();
    const seen: { args: string[]; source: string }[] = [];
    monitor.on('monitor', (_time: string, args: string[], source: string) => {
      seen.push({ args, source });
    });
    try {
      const configBefore = await raw.config('GET', '*');
      const health = await world.health();
      await delay(50);
      const configAfter = await raw.config('GET', '*');
      expect(configAfter).toEqual(configBefore);
      const [, policy] = (await raw.config(
        'GET',
        'maxmemory-policy'
      )) as string[];
      const [, max] = (await raw.config('GET', 'maxmemory')) as string[];
      const role = /^role:(\w+)/m.exec(await raw.info('replication'))?.[1];
      expect(health.redis).toMatchObject({
        info: 'ok',
        evictionPolicy: policy,
        maxMemoryBytes: Number(max),
        role: role === 'master' ? 'primary' : 'replica',
      });
      expect(health.redis.usedMemoryBytes).toBeGreaterThan(0);
      // Every command that names this World's keys only reads.
      const mine = seen.filter((c) =>
        c.args.some((a) => a.startsWith(`${keyPrefix}:`))
      );
      expect(mine.length).toBeGreaterThan(0);
      const reads = new Set([
        'evalsha',
        'eval',
        'zcount',
        'zrangebyscore',
        'zrange',
        'zcard',
        'hget',
      ]);
      for (const { args } of mine) {
        expect(reads).toContain(args[0]!.toLowerCase());
      }
      const configWrites = seen.filter(
        (c) =>
          c.args[0]?.toLowerCase() === 'config' &&
          c.args[1]?.toLowerCase() !== 'get'
      );
      expect(configWrites).toEqual([]);
    } finally {
      monitor.disconnect();
      raw.disconnect();
    }
  });

  it('leaves no timer behind once closed', async () => {
    // Every timer started from now on that neither fired nor was cleared.
    const pending = new Set<NodeJS.Timeout>();
    const { setTimeout: realTimeout, setInterval: realInterval } = globalThis;
    const { clearTimeout: realClear, clearInterval: realClearInterval } =
      globalThis;
    vi.spyOn(globalThis, 'setTimeout').mockImplementation(((
      callback: (...args: unknown[]) => void,
      ms?: number,
      ...args: unknown[]
    ) => {
      const handle = realTimeout(() => {
        pending.delete(handle);
        callback(...args);
      }, ms);
      pending.add(handle);
      return handle;
    }) as typeof setTimeout);
    vi.spyOn(globalThis, 'setInterval').mockImplementation(((
      callback: (...args: unknown[]) => void,
      ms?: number,
      ...args: unknown[]
    ) => {
      const handle = realInterval(callback, ms, ...args);
      pending.add(handle);
      return handle;
    }) as typeof setInterval);
    const forget = (handle: unknown) => {
      pending.delete(handle as NodeJS.Timeout);
    };
    vi.spyOn(globalThis, 'clearTimeout').mockImplementation((handle) => {
      forget(handle);
      realClear(handle);
    });
    vi.spyOn(globalThis, 'clearInterval').mockImplementation((handle) => {
      forget(handle);
      realClearInterval(handle);
    });
    const world = createTestWorld({
      pollIntervalMs: 50,
      diagnostics: {
        sink: () => {},
        flushIntervalMs: 20,
        sampleIntervalMs: 20,
      },
    });
    const delivered = acknowledge(world);
    await world.start();
    await world.queue(QUEUE, { runId: newRunId() });
    await until(
      () => delivered.length,
      (n) => n === 1
    );
    await delay(60);
    expect((await world.health()).diagnostics?.sinkFailures).toBe(0);
    expect(pending.size).toBeGreaterThan(0);
    await world.close();
    await delay(50);
    expect(pending.size).toBe(0);
  });
});
