import {
  createHash,
  hkdfSync,
  type KeyObject,
  timingSafeEqual,
} from 'node:crypto';
import type { WorkflowRun } from '@workflow/world';

/**
 * Opt-in run encryption: the World hands the Workflow SDK one 32-byte
 * AES-256 key per run (`getEncryptionKeyForRun`), and the SDK encrypts and
 * authenticates the payloads it serializes. This module only selects and
 * derives that key; it never encrypts anything itself.
 *
 * Selection depends on nothing but the run id and a pinned, immutable
 * schedule, so every process, before or after the run exists, resolves the
 * same key:
 *
 * 1. The run id's ULID timestamp (its creation time, minted by `start()`)
 *    is compared with the schedule's `activationAt`. Earlier: the run is a
 *    legacy plaintext run and has no key (`undefined`). Never wall time.
 * 2. Otherwise the last version whose `effectiveAt` is not after that
 *    timestamp is the run's version.
 * 3. The run key is `HKDF-SHA-256(IKM = secret of that version,
 *    salt = "better-world-redis/run-key/v1",
 *    info = "better-world-redis/run-key/v1" 0x00 "run" 0x00 domain 0x00
 *    version 0x00 runId, L = 32)`, all strings UTF-8.
 *
 * The schedule is checked against a separately pinned SHA-256 digest, and
 * each secret against its version's one-way `check` value (HKDF with the
 * `"key-check"` label, 16 bytes), so neither a dropped schedule entry nor a
 * wrong secret can make one process select or derive differently from the
 * others. Every mismatch throws when the World is created.
 */

/** Identifies the derivation; part of every HKDF salt and info. */
export const RUN_KEY_LABEL = 'better-world-redis/run-key/v1';
/** The only schedule format this version reads. */
export const RUN_KEY_SCHEDULE_FORMAT = 'better-world-redis/run-key-schedule@1';

const KEY_LENGTH = 32;
const CHECK_LENGTH = 16;
const MIN_SECRET_BYTES = 32;
const MAX_SECRET_BYTES = 1024;
const MAX_VERSIONS = 256;
const VERSION_ID = /^[A-Za-z0-9._-]{1,64}$/;
const DOMAIN = /^[A-Za-z0-9._:/-]{1,128}$/;
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/;
const SHA256_HEX = /^[0-9a-f]{64}$/;
const CHECK_HEX = /^[0-9a-f]{32}$/;
const BASE64 =
  /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
/** `wrun_` and a canonical (uppercase Crockford) ULID. */
const RUN_ID = /^wrun_([0-7][0-9A-HJKMNP-TV-Z]{25})$/;
const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

/** One entry of the key schedule. Nothing here is secret. */
export interface RunKeyVersion {
  /** Names the secret in the key ring. Letters, digits, `.`, `_`, `-`. */
  id: string;
  /** First run creation time (UTC, ISO 8601) this version covers. */
  effectiveAt: string;
  /** `runKeyCheck(secret, { domain, version: id })`: 32 hex digits. */
  check: string;
  /**
   * The secret was deliberately destroyed: runs of this version can no
   * longer be read, and a lookup for one throws. Never the newest version.
   */
  retired?: boolean;
}

/** The complete, ordered key schedule. Nothing here is secret. */
export interface RunKeySchedule {
  format: typeof RUN_KEY_SCHEDULE_FORMAT;
  /**
   * Binds every derived key to this deployment's data; never change it
   * once runs exist. Letters, digits, `.`, `_`, `:`, `/`, `-`.
   */
  domain: string;
  /**
   * Runs created (by run id) before this instant stay plaintext; runs at
   * or after it are encrypted. Equal to the first version's `effectiveAt`.
   */
  activationAt: string;
  /** Strictly increasing `effectiveAt`; the newest is never retired. */
  versions: RunKeyVersion[];
}

/**
 * Run encryption settings (`createWorld({ encryption })`, or the
 * `WORKFLOW_REDIS_ENCRYPTION_*` variables). Off when absent.
 */
export interface RunEncryptionOptions {
  /** The schedule, as an object or its JSON. */
  schedule: RunKeySchedule | string;
  /**
   * `runKeyScheduleSha256(schedule)`, pinned with the build or deployment
   * configuration and not derived from the schedule source at run time.
   */
  scheduleSha256: string;
  /**
   * The secret ring: version id → at least 32 random bytes (raw, or
   * standard base64). One entry for every version that is not retired,
   * none other. Never stored or logged by the World.
   */
  keys: Readonly<Record<string, Uint8Array | string>>;
}

export type RunEncryptionErrorCode =
  | 'ENCRYPTION_CONFIG_INVALID'
  | 'ENCRYPTION_RUN_ID_INVALID'
  | 'ENCRYPTION_KEY_RETIRED';

/**
 * Thrown for invalid encryption settings (when the World is created) and
 * for lookups that cannot resolve a key. Messages name versions, run ids
 * and digests, never secret or derived bytes.
 */
export class RunEncryptionError extends Error {
  readonly code: RunEncryptionErrorCode;
  constructor(code: RunEncryptionErrorCode, message: string) {
    super(message);
    this.name = 'RunEncryptionError';
    this.code = code;
  }
}

const invalid = (message: string) =>
  new RunEncryptionError('ENCRYPTION_CONFIG_INVALID', message);

/** The provider the World exposes; both SDK overloads. */
export interface RunKeyProvider {
  getEncryptionKeyForRun(run: WorkflowRun): Promise<Uint8Array | undefined>;
  getEncryptionKeyForRun(
    runId: string,
    context?: Record<string, unknown>
  ): Promise<Uint8Array | undefined>;
}

interface NormalizedVersion {
  id: string;
  effectiveAt: number;
  check: string;
  retired: boolean;
}

interface NormalizedSchedule {
  domain: string;
  activationAt: number;
  versions: NormalizedVersion[];
}

function utf8(value: string): Buffer {
  return Buffer.from(value, 'utf8');
}

function hkdf(ikm: Uint8Array | KeyObject, info: Buffer, length: number) {
  return new Uint8Array(
    hkdfSync('sha256', ikm, utf8(RUN_KEY_LABEL), info, length)
  );
}

function info(...parts: string[]): Buffer {
  return Buffer.concat(
    [RUN_KEY_LABEL, ...parts].flatMap((part, i) =>
      i === 0 ? [utf8(part)] : [Buffer.from([0]), utf8(part)]
    )
  );
}

/**
 * The run key for `runId` under one version's secret, as documented
 * above. Exported for operator tooling and the test vectors.
 */
export function deriveRunKey(
  secret: Uint8Array,
  scope: { domain: string; version: string; runId: string }
): Uint8Array {
  return hkdf(
    secret,
    info('run', scope.domain, scope.version, scope.runId),
    KEY_LENGTH
  );
}

/**
 * The schedule's `check` value for one secret: a one-way commitment that
 * lets every process refuse a wrong secret at startup. Not a key.
 */
export function runKeyCheck(
  secret: Uint8Array,
  scope: { domain: string; version: string }
): string {
  return Buffer.from(
    hkdf(secret, info('key-check', scope.domain, scope.version), CHECK_LENGTH)
  ).toString('hex');
}

/** Milliseconds of a strict ISO 8601 UTC timestamp within ULID range. */
function timestamp(value: unknown, what: string): number {
  if (typeof value !== 'string' || !TIMESTAMP.test(value)) {
    throw invalid(
      `${what} must be an ISO 8601 UTC timestamp such as 2027-01-01T00:00:00.000Z`
    );
  }
  const ms = Date.parse(value);
  if (
    !Number.isSafeInteger(ms) ||
    ms < 0 ||
    ms > 2 ** 48 - 1 ||
    new Date(ms).toISOString().replace('.000Z', 'Z') !==
      value.replace('.000Z', 'Z')
  ) {
    throw invalid(`${what} is not a valid instant`);
  }
  return ms;
}

function parseSchedule(input: unknown): NormalizedSchedule {
  let schedule = input;
  if (typeof schedule === 'string') {
    try {
      schedule = JSON.parse(schedule);
    } catch {
      // JSON.parse quotes the input in its message; never repeat it.
      throw invalid('The key schedule is not valid JSON');
    }
  }
  if (typeof schedule !== 'object' || schedule === null) {
    throw invalid('The key schedule must be an object');
  }
  const s = schedule as Record<string, unknown>;
  // Field names that are not the schedule's are never repeated: a secret
  // ring pasted here by mistake would be printed (see `keys` below).
  const known = ['format', 'domain', 'activationAt', 'versions'];
  if (Object.keys(s).some((key) => !known.includes(key))) {
    throw invalid(
      `The key schedule has a field other than ${known.join(', ')} (name withheld)`
    );
  }
  if (s.format !== RUN_KEY_SCHEDULE_FORMAT) {
    throw invalid(`The key schedule format must be ${RUN_KEY_SCHEDULE_FORMAT}`);
  }
  if (typeof s.domain !== 'string' || !DOMAIN.test(s.domain)) {
    throw invalid(
      "The key schedule domain must be 1-128 letters, digits, '.', '_', ':', '/' or '-'"
    );
  }
  const activationAt = timestamp(s.activationAt, 'activationAt');
  if (
    !Array.isArray(s.versions) ||
    s.versions.length === 0 ||
    s.versions.length > MAX_VERSIONS
  ) {
    throw invalid(
      `The key schedule needs 1-${MAX_VERSIONS} versions, in effect order`
    );
  }
  const ids = new Set<string>();
  const versions = s.versions.map((entry: unknown, i): NormalizedVersion => {
    if (typeof entry !== 'object' || entry === null) {
      throw invalid(`Key schedule version ${i} must be an object`);
    }
    const v = entry as Record<string, unknown>;
    const fields = ['id', 'effectiveAt', 'check', 'retired'];
    if (Object.keys(v).some((key) => !fields.includes(key))) {
      throw invalid(
        `Key schedule version ${i} has a field other than ${fields.join(', ')} (name withheld)`
      );
    }
    if (typeof v.id !== 'string' || !VERSION_ID.test(v.id)) {
      throw invalid(
        `Key schedule version ${i} needs an id of 1-64 letters, digits, '.', '_' or '-'`
      );
    }
    if (ids.has(v.id)) throw invalid(`Duplicate key version ${v.id}`);
    ids.add(v.id);
    if (typeof v.check !== 'string' || !CHECK_HEX.test(v.check)) {
      throw invalid(
        `Key version ${v.id} needs a check of 32 lowercase hex digits (runKeyCheck)`
      );
    }
    if (v.retired !== undefined && typeof v.retired !== 'boolean') {
      throw invalid(`retired of key version ${v.id} must be a boolean`);
    }
    return {
      id: v.id,
      effectiveAt: timestamp(
        v.effectiveAt,
        `effectiveAt of key version ${v.id}`
      ),
      check: v.check,
      retired: v.retired === true,
    };
  });
  for (let i = 1; i < versions.length; i++) {
    if (versions[i]!.effectiveAt <= versions[i - 1]!.effectiveAt) {
      throw invalid(
        `Key version ${versions[i]!.id} must take effect after ${versions[i - 1]!.id}`
      );
    }
  }
  if (versions[0]!.effectiveAt !== activationAt) {
    throw invalid(
      `The first key version (${versions[0]!.id}) must take effect at activationAt; the schedule may be missing its first entry`
    );
  }
  if (versions.at(-1)!.retired) {
    throw invalid('The newest key version cannot be retired');
  }
  return { domain: s.domain, activationAt, versions };
}

/** The canonical bytes the pinned digest covers. */
function canonical(schedule: NormalizedSchedule): string {
  return JSON.stringify({
    format: RUN_KEY_SCHEDULE_FORMAT,
    domain: schedule.domain,
    activationAt: schedule.activationAt,
    versions: schedule.versions.map((v) => ({
      id: v.id,
      effectiveAt: v.effectiveAt,
      check: v.check,
      retired: v.retired,
    })),
  });
}

/**
 * The SHA-256 (hex) to pin as `scheduleSha256`. It covers the format,
 * domain, activation, every version, its order, check and retirement, with
 * timestamps as milliseconds, so formatting does not change it.
 */
export function runKeyScheduleSha256(schedule: RunKeySchedule | string) {
  return createHash('sha256')
    .update(canonical(parseSchedule(schedule)))
    .digest('hex');
}

function secretBytes(version: string, value: unknown): Buffer {
  let bytes: Buffer;
  if (value instanceof Uint8Array) {
    bytes = Buffer.from(value);
  } else if (typeof value === 'string' && BASE64.test(value)) {
    bytes = Buffer.from(value, 'base64');
  } else {
    throw invalid(
      `The secret of key version ${version} must be bytes or standard base64`
    );
  }
  if (bytes.length < MIN_SECRET_BYTES || bytes.length > MAX_SECRET_BYTES) {
    throw invalid(
      `The secret of key version ${version} must be ${MIN_SECRET_BYTES}-${MAX_SECRET_BYTES} bytes`
    );
  }
  return bytes;
}

/** Validates everything once and returns the provider. */
export function createRunKeyProvider(
  options: RunEncryptionOptions
): RunKeyProvider {
  if (typeof options !== 'object' || options === null) {
    throw invalid('encryption must be an object');
  }
  const schedule = parseSchedule(options.schedule);
  const pinned = options.scheduleSha256;
  if (typeof pinned !== 'string' || !SHA256_HEX.test(pinned)) {
    throw invalid('scheduleSha256 must be 64 lowercase hex digits');
  }
  const actual = createHash('sha256').update(canonical(schedule)).digest('hex');
  if (actual !== pinned) {
    throw invalid(
      `The key schedule does not match the pinned scheduleSha256 (it hashes to ${actual})`
    );
  }
  const ring = options.keys;
  if (typeof ring !== 'object' || ring === null || Array.isArray(ring)) {
    throw invalid('keys must map key version ids to secrets');
  }
  const byId = new Map(schedule.versions.map((v) => [v.id, v]));
  // A name that is not a scheduled version is never repeated: in a mapping
  // written the wrong way round (secret → version id) the name is the secret.
  const unknown = Object.keys(ring).filter((id) => !byId.has(id));
  if (unknown.length > 0) {
    const reversed = unknown.some((id) => {
      const value = (ring as Record<string, unknown>)[id];
      return typeof value === 'string' && byId.has(value);
    });
    throw invalid(
      reversed
        ? 'keys maps secrets to key version ids; it must map each key version id to its secret'
        : `keys has ${unknown.length} ${unknown.length === 1 ? 'name that is not a key version' : 'names that are not key versions'} of the schedule (withheld: a misplaced secret would be printed here)`
    );
  }
  for (const id of Object.keys(ring)) {
    if (byId.get(id)!.retired) {
      throw invalid(`Key version ${id} is retired; remove its secret`);
    }
  }
  const secrets = new Map<string, Buffer>();
  for (const version of schedule.versions) {
    if (version.retired) continue;
    if (!Object.hasOwn(ring, version.id)) {
      throw invalid(`The secret of key version ${version.id} is missing`);
    }
    const secret = secretBytes(version.id, ring[version.id]);
    const check = Buffer.from(
      runKeyCheck(secret, { domain: schedule.domain, version: version.id }),
      'hex'
    );
    if (!timingSafeEqual(check, Buffer.from(version.check, 'hex'))) {
      throw invalid(
        `The secret of key version ${version.id} does not match its check value`
      );
    }
    for (const [other, bytes] of secrets) {
      if (bytes.equals(secret)) {
        throw invalid(
          `Key versions ${other} and ${version.id} use the same secret`
        );
      }
    }
    secrets.set(version.id, secret);
  }

  const { domain, activationAt, versions } = schedule;

  async function getEncryptionKeyForRun(
    runOrId: WorkflowRun | string,
    _context?: Record<string, unknown>
  ): Promise<Uint8Array | undefined> {
    // The context (deployment, start options) is ignored on purpose: it
    // differs between the SDK's call sites, and the key must not.
    const runId =
      typeof runOrId === 'string'
        ? runOrId
        : typeof runOrId === 'object' && runOrId !== null
          ? (runOrId as { runId?: unknown }).runId
          : undefined;
    const match = typeof runId === 'string' ? RUN_ID.exec(runId) : null;
    if (!match) {
      throw new RunEncryptionError(
        'ENCRYPTION_RUN_ID_INVALID',
        'Cannot select an encryption key: the run id is not wrun_ followed by a canonical ULID'
      );
    }
    const createdAt = ulidTime(match[1]!);
    if (createdAt < activationAt) return undefined;
    let version = versions[0]!;
    for (const v of versions) {
      if (v.effectiveAt <= createdAt) version = v;
      else break;
    }
    const secret = secrets.get(version.id);
    if (!secret) {
      throw new RunEncryptionError(
        'ENCRYPTION_KEY_RETIRED',
        `Run ${runId} needs key version ${version.id}, which is retired`
      );
    }
    return deriveRunKey(secret, {
      domain,
      version: version.id,
      runId: runId as string,
    });
  }

  return { getEncryptionKeyForRun } as RunKeyProvider;
}

/** Milliseconds encoded in the first 10 characters of a canonical ULID. */
function ulidTime(ulid: string): number {
  let ms = 0;
  for (let i = 0; i < 10; i++) ms = ms * 32 + CROCKFORD.indexOf(ulid[i]!);
  return ms;
}

type Env = Record<string, string | undefined>;

export const ENCRYPTION_ENV = {
  schedule: 'WORKFLOW_REDIS_ENCRYPTION_SCHEDULE',
  scheduleSha256: 'WORKFLOW_REDIS_ENCRYPTION_SCHEDULE_SHA256',
  keys: 'WORKFLOW_REDIS_ENCRYPTION_KEYS',
} as const;

/**
 * The provider for `createWorld`: from `options` when given, else from the
 * environment, else none (encryption off). Off means none of the three
 * variables is set at all: a partial environment throws, and so does a
 * variable that is set but blank, which is how a failed secret lookup or an
 * emptied deployment setting arrives and must not turn encryption off.
 */
export function resolveRunEncryption(
  options: RunEncryptionOptions | undefined,
  env: Env = process.env
): RunKeyProvider | undefined {
  if (options !== undefined) return createRunKeyProvider(options);
  const names = Object.values(ENCRYPTION_ENV);
  const present = names.filter((name) => env[name] !== undefined);
  if (present.length === 0) return undefined;
  const blank = present.filter((name) => env[name]!.trim() === '');
  if (blank.length > 0) {
    throw invalid(
      `${blank.join(', ')} ${blank.length === 1 ? 'is' : 'are'} set but blank. Run encryption needs all of ${names.join(', ')}; leave all three unset only on a prefix that never had encrypted runs`
    );
  }
  const schedule = env[ENCRYPTION_ENV.schedule];
  const scheduleSha256 = env[ENCRYPTION_ENV.scheduleSha256];
  const keys = env[ENCRYPTION_ENV.keys];
  if (
    schedule === undefined ||
    scheduleSha256 === undefined ||
    keys === undefined
  ) {
    throw invalid(`Run encryption needs all of ${names.join(', ')}`);
  }
  let ring: unknown;
  try {
    ring = JSON.parse(keys);
  } catch {
    // JSON.parse quotes the input in its message, which here is secret.
    throw invalid(
      `${ENCRYPTION_ENV.keys} must be a JSON object of key version ids to base64 secrets`
    );
  }
  if (typeof ring !== 'object' || ring === null || Array.isArray(ring)) {
    throw invalid(
      `${ENCRYPTION_ENV.keys} must be a JSON object of key version ids to base64 secrets`
    );
  }
  return createRunKeyProvider({
    schedule,
    scheduleSha256,
    keys: ring as Record<string, string>,
  });
}
