import type {
  Hook,
  ResolveData,
  Step,
  StepWithoutData,
  Wait,
  WorkflowRun,
  WorkflowRunWithoutData,
} from '@workflow/world';
import { decodeOptional } from '../codec.js';

/**
 * Entity hashes as Redis returns them: field name → raw bytes. Text fields
 * are UTF-8; times are epoch milliseconds as decimal digits; payloads are
 * CBOR blobs encoded in Node (`codec.ts`).
 */
export type Fields = Record<string, Buffer>;

/**
 * A flat `HGETALL` reply (from a script) as `Fields`; empty means absent.
 * A value replied as an integer is the 1-based index of a blob the caller
 * sent (`echo`), whose bytes it holds (`lua/events.ts`, reply echo).
 */
export function fieldsOf(
  flat: unknown,
  echo?: readonly Uint8Array[]
): Fields | undefined {
  if (!Array.isArray(flat) || flat.length === 0) return undefined;
  const fields: Fields = {};
  for (let i = 0; i < flat.length; i += 2) {
    fields[String(flat[i])] = echoed(flat[i + 1], echo) as Buffer;
  }
  return fields;
}

/** A reply value, or the sent blob an integer reply names. */
export function echoed(
  value: unknown,
  echo: readonly Uint8Array[] | undefined
): Buffer | unknown {
  if (typeof value !== 'number') return value;
  const bytes = echo?.[value - 1];
  if (bytes === undefined) {
    throw new Error(`Script replied blob index ${value}, which was not sent`);
  }
  return Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/** `hgetallBuffer` result as `Fields`; an empty hash means absent. */
export function fieldsOfRecord(
  record: Record<string, Buffer> | null | undefined
): Fields | undefined {
  if (!record || Object.keys(record).length === 0) return undefined;
  return record;
}

function text(fields: Fields, name: string): string | undefined {
  return fields[name]?.toString('utf8');
}

function int(fields: Fields, name: string): number | undefined {
  const value = text(fields, name);
  return value === undefined ? undefined : Number(value);
}

function date(fields: Fields, name: string): Date | undefined {
  const ms = int(fields, name);
  return ms === undefined ? undefined : new Date(ms);
}

function json(fields: Fields, name: string): unknown {
  const value = text(fields, name);
  return value === undefined ? undefined : JSON.parse(value);
}

function blob(fields: Fields, name: string): unknown {
  return decodeOptional(fields[name]);
}

/** Only `'none'` trims; anything else reads as `'all'` (rule 6). */
function trims(resolveData: string | undefined): boolean {
  return resolveData === 'none';
}

/**
 * The run's payload fields, dropped from a run read whose `expiredAt` is
 * set (`lua/retention.ts` deletes them in the same step; this is the
 * reader's own guard).
 */
const RUN_PAYLOADS = [
  'input',
  'output',
  'error',
  'executionContext',
  'dynamicWorkflowCode',
] as const;

export function decodeRun(runId: string, fields: Fields): WorkflowRun {
  const expiredAt = date(fields, 'expiredAt');
  if (expiredAt) {
    fields = { ...fields };
    for (const name of RUN_PAYLOADS) delete fields[name];
  }
  const run: Record<string, unknown> = {
    runId,
    status: text(fields, 'status'),
    deploymentId: text(fields, 'deploymentId'),
    workflowName: text(fields, 'workflowName'),
    specVersion: int(fields, 'specVersion'),
    executionContext: blob(fields, 'executionContext'),
    input: blob(fields, 'input'),
    output: blob(fields, 'output'),
    error: blob(fields, 'error'),
    errorCode: text(fields, 'errorCode'),
    attributes: JSON.parse(text(fields, 'attributes') ?? '{}'),
    encryptionPublicKey: text(fields, 'encryptionPublicKey'),
    dynamicWorkflowCode: blob(fields, 'dynamicWorkflowCode'),
    startHook: blob(fields, 'startHook'),
    expiredAt,
    startedAt: date(fields, 'startedAt'),
    completedAt: date(fields, 'completedAt'),
    createdAt: date(fields, 'createdAt'),
    updatedAt: date(fields, 'updatedAt'),
  };
  for (const key of Object.keys(run)) {
    if (run[key] === undefined) delete run[key];
  }
  return run as WorkflowRun;
}

/**
 * The run fields to read for `resolveData`: every field but the payloads
 * `filterRun` drops when it trims, or `undefined` for all of them.
 */
export function runFieldsFor(
  resolveData: ResolveData | undefined
): readonly string[] | undefined {
  return trims(resolveData) ? RUN_FIELDS_WITHOUT_DATA : undefined;
}

const RUN_FIELDS_WITHOUT_DATA = [
  'status',
  'deploymentId',
  'workflowName',
  'specVersion',
  'executionContext',
  'error',
  'errorCode',
  'attributes',
  'encryptionPublicKey',
  'startHook',
  'expiredAt',
  'startedAt',
  'completedAt',
  'createdAt',
  'updatedAt',
] as const;

/** An `HMGET` reply of `names` as `Fields`; all missing means absent. */
export function fieldsOfValues(
  names: readonly string[],
  values: readonly (Buffer | null)[]
): Fields | undefined {
  let fields: Fields | undefined;
  names.forEach((name, i) => {
    const value = values[i];
    if (value === null || value === undefined) return;
    fields ??= {};
    fields[name] = value;
  });
  return fields;
}

export function filterRun(
  run: WorkflowRun,
  resolveData: ResolveData | undefined
): WorkflowRun | WorkflowRunWithoutData {
  if (!trims(resolveData)) return run;
  const { dynamicWorkflowCode: _code, ...rest } = run;
  return { ...rest, input: undefined, output: undefined };
}

/**
 * `expired`: the step's run expired (`lua/retention.ts`), so its payloads
 * read as absent, whether or not cleanup deleted them yet.
 */
export function decodeStep(
  runId: string,
  stepId: string,
  fields: Fields,
  expired = false
): Step {
  const step: Record<string, unknown> = {
    runId,
    stepId,
    stepName: text(fields, 'stepName'),
    status: text(fields, 'status'),
    input: expired ? undefined : blob(fields, 'input'),
    output: expired ? undefined : blob(fields, 'output'),
    error: expired ? undefined : blob(fields, 'error'),
    attempt: int(fields, 'attempt') ?? 0,
    startedAt: date(fields, 'startedAt'),
    completedAt: date(fields, 'completedAt'),
    createdAt: date(fields, 'createdAt'),
    updatedAt: date(fields, 'updatedAt'),
    retryAfter: date(fields, 'retryAfter'),
    specVersion: int(fields, 'specVersion'),
  };
  for (const key of Object.keys(step)) {
    if (step[key] === undefined) delete step[key];
  }
  return step as Step;
}

export function filterStep(
  step: Step,
  resolveData: ResolveData | undefined
): Step | StepWithoutData {
  if (!trims(resolveData)) return step;
  return { ...step, input: undefined, output: undefined };
}

/** Hooks of this World have no Vercel project; these fields are constant. */
const HOOK_OWNER = {
  ownerId: 'redis-owner',
  projectId: 'redis-project',
  environment: 'redis',
} as const;

export function decodeHook(
  runId: string,
  hookId: string,
  fields: Fields
): Hook {
  const hook: Record<string, unknown> = {
    runId,
    hookId,
    token: text(fields, 'token'),
    ...HOOK_OWNER,
    metadata: blob(fields, 'metadata'),
    createdAt: date(fields, 'createdAt'),
    specVersion: int(fields, 'specVersion'),
    isWebhook: text(fields, 'isWebhook') === '1',
    isSystem: text(fields, 'isSystem') === '1',
    tokenRetentionUntil: date(fields, 'tokenRetentionUntil'),
    claimedFrom: json(fields, 'claimedFrom'),
  };
  for (const key of Object.keys(hook)) {
    if (hook[key] === undefined) delete hook[key];
  }
  return hook as Hook;
}

export function filterHook(
  hook: Hook,
  resolveData: ResolveData | undefined
): Hook {
  if (!trims(resolveData)) return hook;
  const { metadata: _metadata, ...rest } = hook;
  return rest;
}

export function decodeWait(
  runId: string,
  correlationId: string,
  fields: Fields
): Wait {
  const wait: Record<string, unknown> = {
    waitId: `${runId}-${correlationId}`,
    runId,
    status: text(fields, 'status'),
    resumeAt: date(fields, 'resumeAt'),
    completedAt: date(fields, 'completedAt'),
    createdAt: date(fields, 'createdAt'),
    updatedAt: date(fields, 'updatedAt'),
    specVersion: int(fields, 'specVersion'),
  };
  for (const key of Object.keys(wait)) {
    if (wait[key] === undefined) delete wait[key];
  }
  return wait as Wait;
}
