import { spawn } from 'node:child_process';
import { createHmac, randomBytes } from 'node:crypto';
import { resolve } from 'node:path';
import { inspect } from 'node:util';
import type { Redis } from 'ioredis';
import { ulid } from 'ulid';
import { afterAll, afterEach, describe, expect, inject, it } from 'vitest';
import { resolveConfig } from '../src/config.js';
import {
  createRunKeyProvider,
  deriveRunKey,
  ENCRYPTION_ENV,
  RUN_KEY_LABEL,
  RUN_KEY_SCHEDULE_FORMAT,
  type RunEncryptionOptions,
  type RunKeySchedule,
  resolveRunEncryption,
  runKeyCheck,
  runKeyScheduleSha256,
} from '../src/encryption.js';
import { createWorld } from '../src/index.js';
import { createTestRedis, uniquePrefix } from './helpers.js';

/** RFC 5869 HKDF-SHA-256, written from the RFC with HMAC alone. */
function rfc5869(
  ikm: Uint8Array,
  salt: Uint8Array,
  info: Uint8Array,
  length: number
): Buffer {
  const prk = createHmac('sha256', salt).update(ikm).digest();
  const blocks: Buffer[] = [];
  let previous = Buffer.alloc(0);
  for (let i = 1; blocks.length * 32 < length; i++) {
    previous = createHmac('sha256', prk)
      .update(Buffer.concat([previous, info, Buffer.from([i])]))
      .digest();
    blocks.push(previous);
  }
  return Buffer.concat(blocks).subarray(0, length);
}

const DOMAIN = 'test-domain';
const T0 = Date.parse('2027-01-01T00:00:00.000Z');
const T1 = Date.parse('2027-06-01T00:00:00.000Z');
const T2 = Date.parse('2028-01-01T00:00:00.000Z');
const iso = (ms: number) => new Date(ms).toISOString();
const runAt = (ms: number) => `wrun_${ulid(ms)}`;

interface Ring {
  secrets: Record<string, Buffer>;
  schedule: RunKeySchedule;
  options: RunEncryptionOptions;
}

/** A fresh three-version ring with ephemeral secrets. */
function makeRing(times = [T0, T1, T2]): Ring {
  const secrets: Record<string, Buffer> = {};
  const versions = times.map((at, i) => {
    const id = `k${i + 1}`;
    secrets[id] = randomBytes(32);
    return {
      id,
      effectiveAt: iso(at),
      check: runKeyCheck(secrets[id]!, { domain: DOMAIN, version: id }),
    };
  });
  const schedule: RunKeySchedule = {
    format: RUN_KEY_SCHEDULE_FORMAT,
    domain: DOMAIN,
    activationAt: iso(times[0]!),
    versions,
  };
  return {
    secrets,
    schedule,
    options: {
      schedule,
      scheduleSha256: runKeyScheduleSha256(schedule),
      keys: secrets,
    },
  };
}

/** Every rendering of secret material a leak could take. */
function secretForms(...values: Uint8Array[]): string[] {
  return values.flatMap((v) => {
    const b = Buffer.from(v);
    return [
      b.toString('base64'),
      b.toString('base64url'),
      b.toString('hex'),
      b.subarray(0, 12).toString('base64'),
      b.subarray(0, 12).toString('hex'),
    ];
  });
}

function expectNoSecret(text: string, values: Uint8Array[]) {
  for (const form of secretForms(...values)) {
    expect(text.includes(form)).toBe(false);
  }
}

/** The error thrown by `fn`, rendered every way it might be logged. */
function thrown(fn: () => unknown): { error: any; text: string } {
  try {
    fn();
  } catch (error) {
    const e = error as any;
    return {
      error,
      text: [
        String(e),
        e?.stack,
        inspect(e, { depth: 10 }),
        JSON.stringify(e),
      ].join('\n'),
    };
  }
  throw new Error('Expected a throw');
}

async function rejection(promise: Promise<unknown>) {
  return promise.then(
    () => {
      throw new Error('Expected a rejection');
    },
    (error) => error
  );
}

describe('run key derivation', () => {
  it('matches an independent RFC 5869 implementation', () => {
    // RFC 5869 test case 1 checks the independent implementation itself.
    expect(
      rfc5869(
        Buffer.alloc(22, 0x0b),
        Buffer.from('000102030405060708090a0b0c', 'hex'),
        Buffer.from('f0f1f2f3f4f5f6f7f8f9', 'hex'),
        42
      ).toString('hex')
    ).toBe(
      '3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865'
    );

    const secret = randomBytes(32);
    const runId = runAt(T1);
    const label = Buffer.from(RUN_KEY_LABEL);
    const info = (...parts: string[]) =>
      Buffer.from([RUN_KEY_LABEL, ...parts].join('\0'));
    expect(
      Buffer.from(
        deriveRunKey(secret, { domain: DOMAIN, version: 'k2', runId })
      ).toString('hex')
    ).toBe(
      rfc5869(secret, label, info('run', DOMAIN, 'k2', runId), 32).toString(
        'hex'
      )
    );
    expect(runKeyCheck(secret, { domain: DOMAIN, version: 'k2' })).toBe(
      rfc5869(secret, label, info('key-check', DOMAIN, 'k2'), 16).toString(
        'hex'
      )
    );
  });

  it('resolves one key from both overloads, before and after the run exists', async () => {
    const ring = makeRing();
    const provider = createRunKeyProvider(ring.options);
    const runId = runAt(T1 + 5);
    const expected = deriveRunKey(ring.secrets.k2!, {
      domain: DOMAIN,
      version: 'k2',
      runId,
    });
    // Before creation `start()` passes its options; later calls pass a
    // deployment or nothing; with the run, it is the whole entity.
    const forms = [
      await provider.getEncryptionKeyForRun(runId),
      await provider.getEncryptionKeyForRun(runId, {}),
      await provider.getEncryptionKeyForRun(runId, {
        deploymentId: 'dpl_other',
        specVersion: 10,
      }),
      await provider.getEncryptionKeyForRun({
        runId,
        deploymentId: 'another-build',
        status: 'running',
      } as never),
    ];
    for (const key of forms) {
      expect(key).toBeInstanceOf(Uint8Array);
      expect(key!.byteLength).toBe(32);
      expect(Buffer.from(key!).equals(Buffer.from(expected))).toBe(true);
    }
    // A second World built from the same settings agrees.
    const other = createRunKeyProvider(ring.options);
    expect(
      Buffer.from((await other.getEncryptionKeyForRun(runId))!).equals(
        Buffer.from(expected)
      )
    ).toBe(true);
    // Each call returns its own copy.
    forms[0]!.fill(0);
    expect(
      Buffer.from((await provider.getEncryptionKeyForRun(runId))!).equals(
        Buffer.from(expected)
      )
    ).toBe(true);
  });

  it('gives separate runs separate keys', async () => {
    const provider = createRunKeyProvider(makeRing().options);
    const a = await provider.getEncryptionKeyForRun(runAt(T1));
    const b = await provider.getEncryptionKeyForRun(runAt(T1));
    expect(Buffer.from(a!).equals(Buffer.from(b!))).toBe(false);
  });

  it('selects by the run id time at the exact boundaries', async () => {
    const ring = makeRing();
    const provider = createRunKeyProvider(ring.options);
    const versionOf = async (ms: number) => {
      const runId = runAt(ms);
      const key = await provider.getEncryptionKeyForRun(runId);
      if (key === undefined) return 'plaintext';
      for (const [id, secret] of Object.entries(ring.secrets)) {
        const k = deriveRunKey(secret, { domain: DOMAIN, version: id, runId });
        if (Buffer.from(k).equals(Buffer.from(key))) return id;
      }
      return 'unknown';
    };
    expect(await versionOf(0)).toBe('plaintext');
    expect(await versionOf(T0 - 1)).toBe('plaintext');
    expect(await versionOf(T0)).toBe('k1');
    expect(await versionOf(T1 - 1)).toBe('k1');
    expect(await versionOf(T1)).toBe('k2');
    expect(await versionOf(T2 - 1)).toBe('k2');
    expect(await versionOf(T2)).toBe('k3');
    expect(await versionOf(2 ** 48 - 1)).toBe('k3');
  });

  it('refuses malformed run ids instead of answering plaintext', async () => {
    const provider = createRunKeyProvider(makeRing().options);
    const good = runAt(T1);
    for (const bad of [
      good.toLowerCase(),
      good.slice(5),
      `wrun_${good.slice(5, -1)}`,
      `wrun_${good.slice(5)}0`,
      `wrun_8${good.slice(6)}`,
      `wrun_${good.slice(5, -1)}U`,
      `wrun_hc_${randomBytes(8).toString('hex')}`,
      ` ${good}`,
      '',
    ]) {
      const error = await rejection(provider.getEncryptionKeyForRun(bad));
      expect(error.code).toBe('ENCRYPTION_RUN_ID_INVALID');
    }
    for (const bad of [{}, { runId: 7 }, null, 42]) {
      const error = await rejection(
        provider.getEncryptionKeyForRun(bad as never)
      );
      expect(error.code).toBe('ENCRYPTION_RUN_ID_INVALID');
    }
  });

  it('pins the schedule independently of the supplied ring', () => {
    const ring = makeRing();
    const { schedule } = ring;
    const pinned = ring.options.scheduleSha256;
    const drop = (i: number) => ({
      ...schedule,
      versions: schedule.versions.filter((_, j) => j !== i),
    });
    const withoutSecret = (id: string) =>
      Object.fromEntries(
        Object.entries(ring.secrets).filter(([k]) => k !== id)
      );

    // An intermediate entry removed, with its secret: the digest refuses it.
    let failure = thrown(() =>
      createRunKeyProvider({
        schedule: drop(1),
        scheduleSha256: pinned,
        keys: withoutSecret('k2'),
      })
    );
    expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
    expect(failure.error.message).toMatch(/pinned scheduleSha256/);

    // The first entry removed: the activation boundary no longer matches
    // the first version, and moving the boundary too changes the digest.
    failure = thrown(() =>
      createRunKeyProvider({
        schedule: drop(0),
        scheduleSha256: pinned,
        keys: withoutSecret('k1'),
      })
    );
    expect(failure.error.message).toMatch(/first key version/);
    failure = thrown(() =>
      createRunKeyProvider({
        schedule: {
          ...drop(0),
          activationAt: schedule.versions[1]!.effectiveAt,
        },
        scheduleSha256: pinned,
        keys: withoutSecret('k1'),
      })
    );
    expect(failure.error.message).toMatch(/pinned scheduleSha256/);

    // A moved boundary or a changed check also changes the digest.
    for (const changed of [
      { ...schedule, domain: 'other-domain' },
      {
        ...schedule,
        versions: schedule.versions.map((v, i) =>
          i === 1 ? { ...v, effectiveAt: iso(T1 + 1) } : v
        ),
      },
    ]) {
      expect(runKeyScheduleSha256(changed)).not.toBe(pinned);
      failure = thrown(() =>
        createRunKeyProvider({ ...ring.options, schedule: changed })
      );
      expect(failure.error.message).toMatch(/pinned scheduleSha256/);
    }

    // Formatting does not: JSON text with whole-second timestamps.
    const reformatted = JSON.stringify(
      {
        ...schedule,
        activationAt: iso(T0).replace('.000Z', 'Z'),
        versions: schedule.versions.map((v) => ({
          ...v,
          effectiveAt: v.effectiveAt.replace('.000Z', 'Z'),
        })),
      },
      null,
      2
    );
    expect(runKeyScheduleSha256(reformatted)).toBe(pinned);
  });

  it('refuses a malformed schedule', () => {
    const { schedule, options } = makeRing();
    const v = schedule.versions;
    const cases: [unknown, RegExp][] = [
      [{ ...schedule, format: 'other' }, /format/],
      [{ ...schedule, extra: 1 }, /field other than format, domain/],
      [
        { ...schedule, versions: [v[0], { ...v[1], secret: 'x' }] },
        /version 1 has a field other than id, effectiveAt/,
      ],
      [{ ...schedule, domain: 'has space' }, /domain/],
      [{ ...schedule, activationAt: '2027-01-01' }, /activationAt/],
      [{ ...schedule, activationAt: '2027-02-30T00:00:00Z' }, /activationAt/],
      [{ ...schedule, versions: [] }, /versions/],
      [{ ...schedule, versions: [v[0], v[0]] }, /Duplicate key version k1/],
      [
        { ...schedule, versions: [v[0], { ...v[1], id: 'k1' }] },
        /Duplicate key version k1/,
      ],
      [{ ...schedule, versions: [v[0], v[2], v[1]] }, /must take effect after/],
      [
        {
          ...schedule,
          versions: [v[0], { ...v[1], effectiveAt: v[0]!.effectiveAt }],
        },
        /must take effect after/,
      ],
      [{ ...schedule, versions: [v[0], { ...v[1], check: 'AB' }] }, /check/],
      [{ ...schedule, versions: [v[0], { ...v[1], id: 'k 2' }] }, /id/],
      [
        { ...schedule, versions: [v[0], { ...v[1], retired: 'yes' }] },
        /retired/,
      ],
      [
        { ...schedule, versions: [v[0], { ...v[1], retired: true }] },
        /newest key version cannot be retired/,
      ],
      ['{not json', /not valid JSON/],
    ];
    for (const [bad, message] of cases) {
      const failure = thrown(() =>
        createRunKeyProvider({ ...options, schedule: bad as never })
      );
      expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
      expect(failure.error.message).toMatch(message);
    }
    expect(
      thrown(() => createRunKeyProvider({ ...options, scheduleSha256: 'ABC' }))
        .error.message
    ).toMatch(/scheduleSha256/);
  });

  it('refuses missing, extra, wrong and malformed secrets without echoing them', () => {
    const ring = makeRing();
    const all = Object.values(ring.secrets);
    const { k1, k2, k3 } = ring.secrets as Record<string, Buffer>;
    const wrong = randomBytes(32);
    const short = randomBytes(31);
    const cases: [Record<string, unknown>, RegExp][] = [
      // A missing historical (first or intermediate) or current secret.
      [{ k2, k3 }, /secret of key version k1 is missing/],
      [{ k1, k3 }, /secret of key version k2 is missing/],
      [{ k1, k2 }, /secret of key version k3 is missing/],
      [
        { k1, k2, k3, k4: randomBytes(32) },
        /1 name that is not a key version of the schedule/,
      ],
      [
        { k1, k2, k3, k4: randomBytes(32), k5: 'k9' },
        /2 names that are not key versions of the schedule/,
      ],
      // Wrong bytes, and secrets swapped between versions.
      [{ k1, k2: wrong, k3 }, /k2 does not match its check value/],
      [{ k1: k2, k2: k1, k3 }, /k1 does not match its check value/],
      [{ k1, k2, k3: short }, /k3 must be 32-1024 bytes/],
      [
        { k1, k2: `${k2!.toString('base64')}!`, k3 },
        /bytes or standard base64/,
      ],
      [{ k1, k2: k2!.toString('base64url'), k3 }, /./],
      [{ k1, k2: k2!.toString('hex'), k3 }, /k2/],
      [{ k1, k2: 42, k3 }, /bytes or standard base64/],
    ];
    for (const [keys, message] of cases) {
      const failure = thrown(() =>
        createRunKeyProvider({ ...ring.options, keys: keys as never })
      );
      expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
      expect(failure.error.message).toMatch(message);
      expect(failure.error.cause).toBeUndefined();
      expectNoSecret(failure.text, [...all, wrong, short]);
    }
    // A mapping written the wrong way round, or a secret pasted as a name:
    // the name is the secret, in whatever text form it was pasted, so no
    // unknown name is ever repeated (a hex secret even looks like an id).
    for (const form of ['base64', 'base64url', 'hex'] as const) {
      const text = (id: string) => ring.secrets[id]!.toString(form);
      const wrongWay: [Record<string, unknown>, RegExp][] = [
        [
          { [text('k1')]: 'k1', [text('k2')]: 'k2', [text('k3')]: 'k3' },
          /maps secrets to key version ids/,
        ],
        [{ k1, k2, [text('k3')]: 'k3' }, /maps secrets to key version ids/],
        [{ k1, k2, k3, [text('k3')]: k3 }, /1 name that is not a key version/],
      ];
      for (const [keys, message] of wrongWay) {
        const failure = thrown(() =>
          createRunKeyProvider({ ...ring.options, keys: keys as never })
        );
        expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
        expect(failure.error.message).toMatch(message);
        expectNoSecret(failure.text, all);
      }
    }
    // A ring pasted where the schedule belongs, either way round.
    for (const form of ['base64', 'base64url', 'hex'] as const) {
      const pasted = Object.fromEntries(
        Object.entries(ring.secrets).map(([id, s]) => [s.toString(form), id])
      );
      for (const schedule of [pasted, { ...ring.schedule, ...pasted }]) {
        const failure = thrown(() =>
          createRunKeyProvider({ ...ring.options, schedule: schedule as never })
        );
        expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
        expect(failure.error.message).toMatch(/name withheld/);
        expectNoSecret(failure.text, all);
      }
    }
    // The same secret under two versions: their checks differ, so it fails
    // the check of one before any comparison.
    const reused = makeRing();
    const sameSecret = {
      ...reused.schedule,
      versions: reused.schedule.versions.map((v) => ({
        ...v,
        check: runKeyCheck(reused.secrets.k1!, {
          domain: DOMAIN,
          version: v.id,
        }),
      })),
    };
    const failure = thrown(() =>
      createRunKeyProvider({
        schedule: sameSecret,
        scheduleSha256: runKeyScheduleSha256(sameSecret),
        keys: {
          k1: reused.secrets.k1!,
          k2: reused.secrets.k1!,
          k3: reused.secrets.k1!,
        },
      })
    );
    expect(failure.error.message).toMatch(/use the same secret/);
  });

  it('fails closed for a retired version and keeps the others', async () => {
    const ring = makeRing();
    const retired = {
      ...ring.schedule,
      versions: ring.schedule.versions.map((v) =>
        v.id === 'k1' ? { ...v, retired: true } : v
      ),
    };
    const settings = {
      schedule: retired,
      scheduleSha256: runKeyScheduleSha256(retired),
      keys: { k2: ring.secrets.k2!, k3: ring.secrets.k3! },
    };
    // Its secret must be gone too.
    expect(
      thrown(() => createRunKeyProvider({ ...settings, keys: ring.secrets }))
        .error.message
    ).toMatch(/k1 is retired; remove its secret/);
    const provider = createRunKeyProvider(settings);
    const old = runAt(T0 + 1);
    const error = await rejection(provider.getEncryptionKeyForRun(old));
    expect(error.code).toBe('ENCRYPTION_KEY_RETIRED');
    expect(error.message).toContain(old);
    expect(await provider.getEncryptionKeyForRun(runAt(T0 - 1))).toBe(
      undefined
    );
    expect(await provider.getEncryptionKeyForRun(runAt(T1))).toHaveLength(32);
  });

  describe('createWorld', () => {
    const saved = { ...process.env };
    afterEach(() => {
      for (const name of Object.values(ENCRYPTION_ENV)) {
        if (saved[name] === undefined) delete process.env[name];
        else process.env[name] = saved[name];
      }
    });

    // `lazyConnect` Worlds: nothing here touches Redis.
    const local = { url: 'redis://127.0.0.1:1', keyPrefix: 'enc-unit' };

    it('exposes no key provider unless configured', async () => {
      for (const name of Object.values(ENCRYPTION_ENV))
        delete process.env[name];
      const world = createWorld(local);
      expect('getEncryptionKeyForRun' in world).toBe(false);
      expect(world.getEncryptionKeyForRun).toBeUndefined();
      await world.close();
      expect(resolveRunEncryption(undefined, {})).toBeUndefined();
    });

    it('reads the environment, and options win over it', async () => {
      const ring = makeRing();
      const env = {
        [ENCRYPTION_ENV.schedule]: JSON.stringify(ring.schedule),
        [ENCRYPTION_ENV.scheduleSha256]: ring.options.scheduleSha256,
        [ENCRYPTION_ENV.keys]: JSON.stringify(
          Object.fromEntries(
            Object.entries(ring.secrets).map(([k, v]) => [
              k,
              v.toString('base64'),
            ])
          )
        ),
      };
      Object.assign(process.env, env);
      const runId = runAt(T1);
      const world = createWorld(local);
      const fromEnv = await world.getEncryptionKeyForRun!(runId);
      expect(
        Buffer.from(fromEnv!).equals(
          Buffer.from(
            deriveRunKey(ring.secrets.k2!, {
              domain: DOMAIN,
              version: 'k2',
              runId,
            })
          )
        )
      ).toBe(true);
      // Nothing secret in the resolved configuration or the World.
      const rendered = [
        JSON.stringify(resolveConfig(local)),
        inspect(world, { depth: 6, showHidden: true }),
      ].join('\n');
      expectNoSecret(rendered, [...Object.values(ring.secrets), fromEnv!]);
      await world.close();

      const other = makeRing();
      const viaOptions = createWorld({ ...local, encryption: other.options });
      const key = await viaOptions.getEncryptionKeyForRun!(runId);
      expect(Buffer.from(key!).equals(Buffer.from(fromEnv!))).toBe(false);
      await viaOptions.close();
    });

    it('refuses partial or malformed environment settings without echoing them', () => {
      const ring = makeRing();
      const keysJson = JSON.stringify(
        Object.fromEntries(
          Object.entries(ring.secrets).map(([k, v]) => [
            k,
            v.toString('base64'),
          ])
        )
      );
      const full = {
        [ENCRYPTION_ENV.schedule]: JSON.stringify(ring.schedule),
        [ENCRYPTION_ENV.scheduleSha256]: ring.options.scheduleSha256,
        [ENCRYPTION_ENV.keys]: keysJson,
      };
      for (const name of Object.values(ENCRYPTION_ENV)) {
        const partial = { ...full, [name]: undefined };
        const failure = thrown(() => resolveRunEncryption(undefined, partial));
        expect(failure.error.message).toMatch(/needs all of/);
        expectNoSecret(failure.text, Object.values(ring.secrets));
      }
      // Set but blank is not "off": one blank, or all three, refuses to
      // start, through `createWorld` too.
      const blanks = ['', ' ', '\n\t'];
      for (const blank of blanks) {
        for (const name of Object.values(ENCRYPTION_ENV)) {
          const failure = thrown(() =>
            resolveRunEncryption(undefined, { ...full, [name]: blank })
          );
          expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
          expect(failure.error.message).toContain(`${name} is set but blank`);
          expectNoSecret(failure.text, Object.values(ring.secrets));
        }
        const allBlank = Object.fromEntries(
          Object.values(ENCRYPTION_ENV).map((name) => [name, blank])
        );
        expect(
          thrown(() => resolveRunEncryption(undefined, allBlank)).error.message
        ).toMatch(/are set but blank\. Run encryption needs all of/);
        Object.assign(process.env, allBlank);
        expect(thrown(() => createWorld(local)).error.code).toBe(
          'ENCRYPTION_CONFIG_INVALID'
        );
      }
      for (const keys of [
        keysJson.slice(0, -2),
        `[${keysJson}]`,
        `${keysJson} trailing`,
      ]) {
        const failure = thrown(() =>
          resolveRunEncryption(undefined, {
            ...full,
            [ENCRYPTION_ENV.keys]: keys,
          })
        );
        expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
        expect(failure.error.cause).toBeUndefined();
        expectNoSecret(failure.text, Object.values(ring.secrets));
      }
      // createWorld throws the same, before connecting.
      Object.assign(process.env, full, {
        [ENCRYPTION_ENV.keys]: keysJson.slice(0, -2),
      });
      const failure = thrown(() => createWorld(local));
      expect(failure.error.code).toBe('ENCRYPTION_CONFIG_INVALID');
      expectNoSecret(failure.text, Object.values(ring.secrets));
    });
  });
});

// ---------------------------------------------------------------------------
// A real Workflow SDK round trip: `@workflow/world-testing` server processes
// run the prebuilt workflows on the built World, and the client fixture
// starts, resumes and reads runs from its own process.

const ROOT = resolve(import.meta.dirname, '..');
const SERVER = resolve(
  ROOT,
  'node_modules/@workflow/world-testing/dist/src/server.mjs'
);
const CLIENT = resolve(ROOT, 'test/fixtures/encrypted-workflow.ts');
const HOOKS = 'workflows/hooks.ts';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Env = Record<string, string>;

/** The child environment: the test Redis and prefix, nothing inherited. */
function childEnv(prefix: string, extra: Env): Env {
  const env: Env = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && !k.startsWith('WORKFLOW_') && k !== 'REDIS_URL') {
      env[k] = v;
    }
  }
  return {
    ...env,
    WORKFLOW_TARGET_WORLD: resolve(ROOT, 'dist/index.js'),
    WORKFLOW_REDIS_URL: inject('redisUrl'),
    WORKFLOW_REDIS_KEY_PREFIX: prefix,
    WORKFLOW_REDIS_POLL_INTERVAL_MS: '50',
    // The servers here are killed, not closed. Whatever a killed one held
    // is delivered again when its lease lapses: within seconds, not after
    // the default 30.
    WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS: '5000',
    ...extra,
  };
}

interface Server {
  ready: Promise<number>;
  output(): string;
  stop(): Promise<void>;
}

function startWorldServer(prefix: string, extra: Env): Server {
  const proc = spawn('node', [SERVER], {
    stdio: ['ignore', 'pipe', 'pipe', 'pipe'],
    env: { ...childEnv(prefix, extra), CONTROL_FD: '3' },
  });
  let out = '';
  proc.stdout!.on('data', (c) => (out += c));
  proc.stderr!.on('data', (c) => (out += c));
  const ready = new Promise<number>((resolveReady, reject) => {
    let control = '';
    (proc.stdio[3] as NodeJS.ReadableStream).on('data', (c) => {
      control += c;
      const line = control.split('\n')[0]!;
      if (control.includes('\n')) resolveReady(JSON.parse(line).info.port);
    });
    proc.once('exit', (code) => reject(new Error(`server exited (${code})`)));
  });
  ready.catch(() => {});
  return {
    ready,
    output: () => out,
    stop: () =>
      new Promise((done) => {
        if (proc.exitCode !== null || proc.signalCode !== null) return done();
        proc.once('exit', () => done());
        proc.kill();
      }),
  };
}

function client(
  prefix: string,
  extra: Env,
  command: string,
  input: unknown
): Promise<any> {
  return new Promise((done, fail) => {
    const proc = spawn('node', [CLIENT, command, JSON.stringify(input)], {
      env: childEnv(prefix, extra),
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    let err = '';
    proc.stdout.on('data', (c) => (out += c));
    proc.stderr.on('data', (c) => (err += c));
    proc.once('exit', () => {
      const line = out.trim().split('\n').at(-1) ?? '';
      try {
        done({ ...JSON.parse(line), stderr: err });
      } catch {
        fail(new Error(`client ${command} printed no answer: ${err}`));
      }
    });
  });
}

/** The environment that carries one ring, as an operator would set it. */
function encryptionEnv(
  schedule: RunKeySchedule,
  secrets: Record<string, Uint8Array>
): Env {
  return {
    [ENCRYPTION_ENV.schedule]: JSON.stringify(schedule),
    [ENCRYPTION_ENV.scheduleSha256]: runKeyScheduleSha256(schedule),
    [ENCRYPTION_ENV.keys]: JSON.stringify(
      Object.fromEntries(
        Object.entries(secrets).map(([k, v]) => [
          k,
          Buffer.from(v).toString('base64'),
        ])
      )
    ),
  };
}

/**
 * Every key under `prefix`: `all` holds its names and values, raw and with
 * each base64 run decoded, for the sentinel scan; `values` only the values
 * (a field name such as `encryptionPublicKey` is no payload).
 */
async function dump(redis: Redis, prefix: string) {
  const out = new Map<string, { all: Buffer; values: Buffer }>();
  const join = (parts: Buffer[]) =>
    Buffer.concat(parts.flatMap((p) => [p, Buffer.from([0])]));
  for (const key of await redis.keys(`${prefix}:*`)) {
    const type = await redis.type(key);
    let names: Buffer[] = [];
    let values: Buffer[] = [];
    if (type === 'string') values = [(await redis.getBuffer(key))!];
    else if (type === 'hash') {
      const entries = Object.entries(await redis.hgetallBuffer(key));
      names = entries.map(([field]) => Buffer.from(field));
      values = entries.map(([, value]) => value);
    } else if (type === 'list') values = await redis.lrangeBuffer(key, 0, -1);
    else if (type === 'set') values = await redis.smembersBuffer(key);
    else if (type === 'zset') values = await redis.zrangeBuffer(key, 0, -1);
    else if (type === 'stream') {
      values = (await redis.xrangeBuffer(key, '-', '+')).flatMap(
        ([, fields]) => fields
      );
    }
    const raw = join([...names, ...values]);
    const decoded = (
      raw.toString('latin1').match(/[A-Za-z0-9+/]{16,}={0,2}/g) ?? []
    ).map((run) => Buffer.from(run, 'base64'));
    out.set(key, {
      all: Buffer.concat([raw, ...decoded]),
      values: join(values),
    });
  }
  return out;
}

function keysContaining(
  contents: Map<string, { all: Buffer }>,
  needle: string
) {
  return [...contents]
    .filter(([, { all }]) => all.includes(needle))
    .map(([key]) => key);
}

describe('real SDK round trip', () => {
  const redis = createTestRedis();
  const servers: Server[] = [];
  const serve = (prefix: string, env: Env) => {
    const server = startWorldServer(prefix, env);
    servers.push(server);
    return server;
  };
  afterAll(async () => {
    await Promise.all(servers.map((s) => s.stop()));
    redis.disconnect();
  });

  it('encrypts each claimed surface across workers, rotation and restart', {
    timeout: 240_000,
  }, async () => {
    const prefix = uniquePrefix('encryption');
    const tag = randomBytes(6).toString('hex');
    const sentinel = (run: string, what: string) => `S${tag}-${run}-${what}`;
    const token = (run: string) => `tok-${tag}-${run}`;
    const inspector = createWorld({
      url: inject('redisUrl'),
      keyPrefix: prefix,
      skipWorkers: true,
    });
    const until = async <T>(
      what: string,
      probe: () => Promise<T | undefined>,
      timeoutMs = 30_000
    ): Promise<T> => {
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const value = await probe().catch(() => undefined);
        if (value !== undefined) return value;
        if (Date.now() > deadline) throw new Error(`Timed out: ${what}`);
        await sleep(100);
      }
    };
    const hookReady = (run: string) =>
      until(`hook of ${run}`, () => inspector.hooks.getByToken(token(run)));
    const statusOf = async (runId: string) =>
      (await inspector.runs.get(runId)).status;
    const finished = (runId: string, status = 'completed') =>
      until(`${runId} ${status}`, async () =>
        (await statusOf(runId)) === status ? true : undefined
      );

    try {
      // 1. A key-unaware build creates a legacy run and a failing run.
      const legacy = serve(prefix, {});
      await legacy.ready;
      const startHookRun = (env: Env, run: string, retention?: 0) =>
        client(prefix, env, 'start', {
          file: HOOKS,
          workflow: 'collectWithHook',
          args: [token(run), sentinel(run, 'input')],
          ...(retention === 0 && { retention }),
        });
      const L = await startHookRun({}, 'L');
      const LF = await client(prefix, {}, 'start', {
        file: HOOKS,
        workflow: 'registerUntilTerminal',
        args: [token('LF'), true],
      });
      await hookReady('L');
      await finished(LF.runId, 'failed');
      await legacy.stop();

      // 2. The complete ring reaches every process before activation.
      const s1 = randomBytes(32);
      const s2 = randomBytes(32);
      const activation = Date.now() + 8_000;
      const rotation = activation + 5_000;
      const domain = `test:${tag}`;
      const version = (id: string, at: number, secret: Buffer) => ({
        id,
        effectiveAt: iso(at),
        check: runKeyCheck(secret, { domain, version: id }),
      });
      const schedule: RunKeySchedule = {
        format: RUN_KEY_SCHEDULE_FORMAT,
        domain,
        activationAt: iso(activation),
        versions: [version('v1', activation, s1), version('v2', rotation, s2)],
      };
      const ring = encryptionEnv(schedule, { v1: s1, v2: s2 });
      const provider = createRunKeyProvider({
        schedule,
        scheduleSha256: runKeyScheduleSha256(schedule),
        keys: { v1: s1, v2: s2 },
      });
      const versionOf = async (runId: string) => {
        const key = await provider.getEncryptionKeyForRun(runId);
        if (!key) return 'plaintext';
        for (const [id, secret] of [
          ['v1', s1],
          ['v2', s2],
        ] as const) {
          const k = deriveRunKey(secret, { domain, version: id, runId });
          if (Buffer.from(k).equals(Buffer.from(key))) return id;
        }
        return 'unknown';
      };

      // A worker with a wrong secret refuses to start, and says nothing
      // secret on the way out.
      const wrong = randomBytes(32);
      const misconfigured = serve(prefix, {
        ...ring,
        [ENCRYPTION_ENV.keys]: encryptionEnv(schedule, { v1: s1, v2: wrong })[
          ENCRYPTION_ENV.keys
        ]!,
      });
      await expect(misconfigured.ready).rejects.toThrow(/server exited/);
      expect(misconfigured.output()).toMatch(
        /secret of key version v2 does not match its check value/
      );
      expectNoSecret(misconfigured.output(), [s1, s2, wrong]);

      const A = serve(prefix, ring);
      const B = serve(prefix, ring);
      await Promise.all([A.ready, B.ready]);

      // Before activation the run id selects plaintext.
      const P = await startHookRun(ring, 'P');
      expect(P.ok).toBe(true);
      expect(await versionOf(P.runId)).toBe('plaintext');
      expect(Date.now()).toBeLessThan(activation);

      // 3. Activation: v1 runs, a zero-retention one among them. The
      // legacy run replays on the key-aware workers.
      await sleep(activation - Date.now() + 50);
      const R1 = await startHookRun(ring, 'R1');
      const Z = await startHookRun(ring, 'Z', 0);
      expect(await versionOf(R1.runId)).toBe('v1');
      expect(await versionOf(Z.runId)).toBe('v1');
      await client(prefix, ring, 'resume', {
        token: token('L'),
        payload: { data: sentinel('L', 'hook'), done: true },
      });
      await finished(L.runId);
      expect((await client(prefix, ring, 'result', L)).value).toEqual({
        collected: [{ data: sentinel('L', 'hook'), done: true }],
      });

      // 4. Rotation: v2 runs, one of them failing.
      await sleep(rotation - Date.now() + 50);
      const R2 = await startHookRun(ring, 'R2');
      const F = await client(prefix, ring, 'start', {
        file: HOOKS,
        workflow: 'registerUntilTerminal',
        args: [token('F'), true],
      });
      expect(await versionOf(R2.runId)).toBe('v2');
      expect(await versionOf(F.runId)).toBe('v2');
      await Promise.all(['P', 'R1', 'R2', 'Z'].map(hookReady));
      await finished(F.runId, 'failed');

      // 5. One worker restarts while the runs wait; the new process and the
      // surviving one finish them.
      await A.stop();
      const A2 = serve(prefix, ring);
      await A2.ready;
      await Promise.all(
        ['P', 'R1', 'R2', 'Z'].map(async (run) => {
          const resumed = await client(prefix, ring, 'resume', {
            token: token(run),
            payload: { data: sentinel(run, 'hook'), done: true },
          });
          expect(resumed.ok, run).toBe(true);
        })
      );
      const runs = { P, R1, R2 };
      await Promise.all(
        Object.entries(runs).map(async ([run, { runId }]) => {
          await finished(runId);
          const result = await client(prefix, ring, 'result', { runId });
          expect(result.value, run).toEqual({
            collected: [{ data: sentinel(run, 'hook'), done: true }],
          });
          const read = await client(prefix, ring, 'read', { runId });
          expect(read.text, run).toContain('hookCreated');
          expect(read.text, run).toContain(sentinel(run, 'hook'));
        })
      );
      await finished(Z.runId);
      const expired = await client(prefix, ring, 'result', Z);
      expect(expired.error.name).toBe('RunExpiredError');

      // 6. Redis holds no plaintext sentinel of an encrypted run. The
      // plaintext runs prove the scan sees every surface.
      const contents = await dump(redis, prefix);
      const at = (needle: string) => keysContaining(contents, needle);
      const surface = (keys: string[], part: string) =>
        keys.some((k) => k.includes(part));
      for (const run of ['L', 'P']) {
        const input = at(sentinel(run, 'input'));
        const hook = at(sentinel(run, 'hook'));
        expect(surface(input, ':run'), `${run} input`).toBe(true);
        expect(surface(input, ':evd'), `${run} input event`).toBe(true);
        expect(surface(hook, ':run'), `${run} return value`).toBe(true);
        expect(surface(hook, ':step:'), `${run} step`).toBe(true);
        expect(surface(hook, ':evd'), `${run} hook payload`).toBe(true);
        expect(surface(hook, ':stream:'), `${run} stream`).toBe(true);
      }
      expect(at('Intentional terminal failure').length).toBeGreaterThan(0);
      expect(
        at('Intentional terminal failure').every((k) => k.includes(LF.runId))
      ).toBe(true);
      for (const run of ['R1', 'R2', 'Z']) {
        expect(at(sentinel(run, 'input')), `${run} input`).toEqual([]);
        expect(at(sentinel(run, 'hook')), `${run} hook`).toEqual([]);
      }
      // The surfaces exist and hold `encr` payloads.
      for (const { runId } of [R1, R2]) {
        const ulidPart = runId.slice('wrun_'.length);
        const mine = [...contents].filter(([k]) => k.includes(ulidPart));
        for (const part of [':run', ':evd', ':step:', ':stream:']) {
          expect(
            mine.some(
              ([k, { values }]) => k.includes(part) && values.includes('encr')
            ),
            `${runId} ${part}`
          ).toBe(true);
        }
      }
      expect(
        [...contents].some(
          ([k, { values }]) => k.includes(F.runId) && values.includes('encr')
        )
      ).toBe(true);

      // 7. Zero retention: once maintenance purges Z, nothing of it needs a
      // key. Retiring v1 then breaks only retained v1 data, explicitly.
      let left: string[] = [];
      await until(
        'purge of Z',
        async () => {
          left = [...(await dump(redis, prefix))]
            .filter(
              ([k, { values }]) =>
                k.includes(Z.runId.slice(5)) && values.includes('encr')
            )
            .map(([k]) => k);
          return left.length === 0 ? true : undefined;
        },
        60_000
      ).catch((error) => {
        throw new Error(`${error.message}: ${left.join(', ')}`);
      });
      const retiredSchedule: RunKeySchedule = {
        ...schedule,
        versions: schedule.versions.map((v) =>
          v.id === 'v1' ? { ...v, retired: true } : v
        ),
      };
      const retired = encryptionEnv(retiredSchedule, { v2: s2 });
      const zRun = await inspector.runs.get(Z.runId);
      expect(zRun.expiredAt).toBeInstanceOf(Date);
      expect(zRun.input).toBeUndefined();
      const r1Retired = await client(prefix, retired, 'result', R1);
      expect(r1Retired.ok).toBe(false);
      expect(r1Retired.error.message).toMatch(
        /needs key version v1, which is retired/
      );
      expect((await client(prefix, retired, 'result', R2)).value).toEqual({
        collected: [{ data: sentinel('R2', 'hook'), done: true }],
      });
      expect((await client(prefix, retired, 'result', P)).value).toEqual({
        collected: [{ data: sentinel('P', 'hook'), done: true }],
      });
      // The purged run needs no key: it answers as expired, not retired.
      const zRetired = await client(prefix, retired, 'result', Z);
      expect(zRetired.error.name).toBe('RunExpiredError');

      // 8. A key-unaware worker never runs an encrypted run as plaintext:
      // its delivery fails the run, and that run stays failed. A rollback to
      // a compatible ring serves the runs it never touched.
      await Promise.all([A2.stop(), B.stop()]);
      const unaware = serve(prefix, {});
      await unaware.ready;
      const M = await client(prefix, ring, 'start', {
        file: 'workflows/addition.ts',
        workflow: 'addition',
        args: [20, 22],
      });
      expect(await versionOf(M.runId)).toBe('v2');
      await finished(M.runId, 'failed');
      expect(unaware.output()).toMatch(
        /Encrypted data encountered but no encryption key is available/
      );
      await unaware.stop();
      const rollback = serve(prefix, ring);
      await rollback.ready;
      const N = await client(prefix, ring, 'start', {
        file: 'workflows/addition.ts',
        workflow: 'addition',
        args: [40, 2],
      });
      await finished(N.runId);
      expect((await client(prefix, ring, 'result', N)).value).toBe(42);
      expect(await statusOf(M.runId)).toBe('failed');

      // Nothing secret in any process output or client error.
      const outputs = [
        ...servers.map((s) => s.output()),
        JSON.stringify([r1Retired, zRetired, expired]),
      ].join('\n');
      const derived = await Promise.all(
        [P, R1, R2, Z, M, N].map(
          async ({ runId }) =>
            (await provider.getEncryptionKeyForRun(runId)) ?? new Uint8Array()
        )
      );
      expectNoSecret(outputs, [
        s1,
        s2,
        wrong,
        ...derived.filter((k) => k.byteLength > 0),
      ]);
    } finally {
      await inspector.close();
    }
  });
});
