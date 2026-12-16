import { createHash } from 'node:crypto';
import {
  START_HOOK_ADMISSION_REJECTED,
  WorkflowWorldError,
} from '@workflow/errors';
import type {
  AnyEventRequest,
  AttributeChange,
  BatchEventRequest,
  CreateEventBatchParams,
  CreateEventParams,
  StartHook,
} from '@workflow/world';
import {
  EventTypeSchema,
  getQueueTopicPrefix,
  getRunQueueNamespace,
  isChildEntityCreationEvent,
  isRateEventType,
  isStartHookId,
  readRunRetention,
  SPEC_VERSION_CURRENT,
  START_HOOK_CANDIDATE_MAX_AGE_MS,
  startHookId,
  ulidToDate,
  validateAttributeChanges,
  validateUlidTimestamp,
} from '@workflow/world';
import { encode } from '../codec.js';
import { isStrictDeploymentId } from '../config.js';
import { badRequest } from '../errors.js';
import { userStreamName } from '../streamer.js';
import { rateScriptRequest } from './rate.js';

const DAY_MS = 24 * 60 * 60 * 1000;

/** The longest `tokenRetentionUntil` a hook may ask for (the Postgres default). */
export const HOOK_RETENTION_LIMIT_MS = 30 * DAY_MS;

/**
 * Payload blobs (an entity's own copy) that a stored eventData usually
 * holds byte for byte, and the blobs that hold them.
 */
const JOIN_PARTS = new Set([
  'input',
  'output',
  'error',
  'executionContext',
  'metadata',
  'startHookMetadata',
]);
const JOIN_HOLDERS = new Set([
  'eventData',
  'stepCreatedData',
  'runCreatedData',
  'eventDataWithoutInput',
]);
/** A payload smaller than this is sent twice: a join would not pay. */
const JOIN_MIN_BYTES = 64;

/** The run fields a `run_created` (or a resilient `run_started`) carries. */
interface RunCreationData {
  deploymentId: string;
  workflowName: string;
  input: unknown;
  executionContext?: Record<string, unknown>;
  attributes?: Record<string, string>;
  allowReservedAttributes?: true;
  encryptionPublicKey?: string;
  dynamicWorkflowCode?: unknown;
  dynamicWorkflowCodeRef?: string;
  startHook?: StartHook;
}

/** The create script's request (ARGV[2], JSON) and its blobs (ARGV[3..]). */
export interface CreateScriptArgs {
  request: Record<string, unknown> & { blobs: string[] };
  blobs: Uint8Array[];
  /**
   * Every blob's bytes by its reply index less one: the blobs sent, then
   * the joined ones (see `lua/events.ts`, reply echo).
   */
  echo: Uint8Array[];
}

function asBuffer(bytes: Uint8Array): Buffer {
  return Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/**
 * Splits each holder blob around the payload blobs it contains, so a
 * payload crosses the wire once; the script joins the parts back into the
 * exact bytes encoded here (`req.joins`). Only byte matches are used, so
 * the join is the holder's bytes whatever the encoding.
 */
function joinBlobs(
  names: string[],
  blobs: Uint8Array[]
): Pick<CreateScriptArgs, 'blobs' | 'echo'> & {
  names: string[];
  joins?: string[][];
} {
  const parts = names
    .map((name, i) => ({ name, bytes: asBuffer(blobs[i] as Uint8Array) }))
    .filter(
      ({ name, bytes }) =>
        JOIN_PARTS.has(name) && bytes.length >= JOIN_MIN_BYTES
    )
    .sort((a, b) => b.bytes.length - a.bytes.length);
  if (parts.length === 0) return { names, blobs, echo: blobs };
  const sentNames: string[] = [];
  const sentBlobs: Uint8Array[] = [];
  const joins: string[][] = [];
  const joined: Uint8Array[] = [];
  names.forEach((name, i) => {
    const bytes = asBuffer(blobs[i] as Uint8Array);
    if (!JOIN_HOLDERS.has(name)) {
      sentNames.push(name);
      sentBlobs.push(bytes);
      return;
    }
    // Literal pieces (Buffers) and payload blob names, in order.
    let segments: (Buffer | string)[] = [bytes];
    for (const part of parts) {
      const at = segments.findIndex(
        (segment) =>
          typeof segment !== 'string' && segment.indexOf(part.bytes) >= 0
      );
      if (at < 0) continue;
      const segment = segments[at] as Buffer;
      const offset = segment.indexOf(part.bytes);
      segments = [
        ...segments.slice(0, at),
        segment.subarray(0, offset),
        part.name,
        segment.subarray(offset + part.bytes.length),
        ...segments.slice(at + 1),
      ];
    }
    if (segments.length === 1) {
      sentNames.push(name);
      sentBlobs.push(bytes);
      return;
    }
    const join = [name];
    segments.forEach((segment, k) => {
      if (typeof segment === 'string') {
        join.push(segment);
      } else if (segment.length > 0) {
        const piece = `${name}#${k}`;
        sentNames.push(piece);
        sentBlobs.push(segment);
        join.push(piece);
      }
    });
    joins.push(join);
    joined.push(bytes);
  });
  if (joins.length === 0) return { names, blobs, echo: blobs };
  return {
    names: sentNames,
    blobs: sentBlobs,
    joins,
    echo: [...sentBlobs, ...joined],
  };
}

type Data = Record<string, unknown>;

function msOf(value: unknown): number | undefined {
  if (value === undefined || value === null) return undefined;
  const ms = new Date(value as string | number | Date).getTime();
  return Number.isFinite(ms) ? ms : undefined;
}

function withoutUndefined(data: Data): Data {
  const out: Data = {};
  for (const [key, value] of Object.entries(data)) {
    if (value !== undefined) out[key] = value;
  }
  return out;
}

function attributeChangesOf(attributes: Record<string, string> | undefined) {
  return Object.entries(attributes ?? {}).map(([key, value]) => ({
    key,
    value,
  }));
}

/**
 * Zero retention, decided once, at creation: only the literal `'0'` of
 * `$retention` (`readRunRetention`, shared with every World). A value this
 * version does not implement keeps the World's default, with a warning.
 */
function retentionOf(
  runId: string,
  attributes: Record<string, string> | undefined
): '0' | undefined {
  const retention = readRunRetention(attributes);
  if (retention.unsupported) {
    console.warn(
      `[better-world-redis] run "${runId}" asked for retention ${JSON.stringify(retention.raw)}, which this World does not implement (only "0"); keeping its data.`
    );
  }
  return retention.mode === 'none' ? '0' : undefined;
}

/** Run fields for `create_run` in the script, plus their blobs. */
function runFields(
  runId: string,
  data: RunCreationData,
  specVersion: number,
  blob: (name: string, value: unknown) => void
): Data {
  validateAttributeChanges(attributeChangesOf(data.attributes), {
    allowReservedAttributes: data.allowReservedAttributes === true,
  });
  if (data.dynamicWorkflowCodeRef !== undefined) {
    // This World implements no `uploadDynamicWorkflowCode`, so no ref can
    // name code it holds.
    throw badRequest(
      'The Redis World does not support dynamicWorkflowCodeRef; send dynamicWorkflowCode inline'
    );
  }
  blob('input', data.input);
  blob('executionContext', data.executionContext);
  blob('dynamicWorkflowCode', data.dynamicWorkflowCode);
  const retention = retentionOf(runId, data.attributes);
  return withoutUndefined({
    deploymentId: data.deploymentId,
    workflowName: data.workflowName,
    specVersion,
    encryptionPublicKey: data.encryptionPublicKey,
    attributes: JSON.stringify(data.attributes ?? {}),
    queuePrefix: recordedQueuePrefix(data.executionContext),
    retention,
    // Its default user stream, which zero retention needs to own.
    streamBase: retention === '0' ? userStreamName(runId) : undefined,
  });
}

/**
 * The queue prefix a run's orchestrator wakes travel on, when its creation
 * recorded a valid namespace (`executionContext.queueNamespace`): stored on
 * the run (`queuePrefix`) so the queue sends every SDK-shaped wake of the
 * run there, whichever namespace its producer defaults to. `undefined`
 * when none is recorded: the World's configured namespace then applies,
 * as `getRunQueueNamespace` documents.
 */
export function recordedQueuePrefix(
  executionContext: unknown
): string | undefined {
  const namespace = getRunQueueNamespace(executionContext);
  return namespace === undefined
    ? undefined
    : getQueueTopicPrefix('workflow', namespace);
}

/**
 * Strict routing pins every run it creates to one build: a creation that
 * names none (`'redis'`, `'latest'`, a version tag, a malformed id) is
 * refused before anything is written, as the queue refuses its start
 * message. Runs already stored are read as they are.
 */
function deploymentRefusal(
  strict: boolean,
  deploymentId: unknown
): string | undefined {
  if (!strict || isStrictDeploymentId(deploymentId)) {
    return undefined;
  }
  return `Workflow run names deployment ${JSON.stringify(deploymentId)}, which strict routing cannot pin: name one build`;
}

/**
 * The stored `run_created` eventData: a dynamic run's code lives on the run,
 * never on its creation event, and a start hook is stored with its hook id.
 */
function storedRunCreatedData(runId: string, data: RunCreationData): Data {
  const {
    dynamicWorkflowCode: _code,
    dynamicWorkflowCodeRef: _ref,
    ...rest
  } = data;
  return withoutUndefined({
    ...rest,
    ...(rest.startHook && {
      startHook: { ...rest.startHook, hookId: startHookId(runId) },
    }),
  });
}

function admissionRejected(
  message: string,
  reason: 'invalid' | 'expired'
): WorkflowWorldError {
  return new WorkflowWorldError(message, {
    status: 400,
    code: START_HOOK_ADMISSION_REJECTED,
    reason,
  });
}

/**
 * The start hook part of an admitting write (`run_created` or a resilient
 * `run_started`), for `decide_start_hook` in the script. A request the World
 * will never admit is refused here, permanently (`START_HOOK_ADMISSION_REJECTED`).
 */
function startHookRequest(
  runId: string,
  startHook: StartHook,
  nowMs: number,
  blob: (name: string, value: unknown) => void
): Data {
  if (typeof startHook?.token !== 'string' || startHook.token === '') {
    throw admissionRejected('startHook requires a non-empty token', 'invalid');
  }
  const retentionUntil = msOf(startHook.tokenRetentionUntil);
  if (
    startHook.tokenRetentionUntil !== undefined &&
    (retentionUntil === undefined ||
      retentionUntil > nowMs + HOOK_RETENTION_LIMIT_MS)
  ) {
    throw admissionRejected(
      `Hook minimum retention cannot exceed ${HOOK_RETENTION_LIMIT_MS / DAY_MS} days in the Redis World.`,
      'invalid'
    );
  }
  const candidateMs =
    ulidToDate(runId.slice('wrun_'.length))?.getTime() ?? nowMs;
  const until = candidateMs + START_HOOK_CANDIDATE_MAX_AGE_MS;
  const hookId = startHookId(runId);
  blob('startHookMetadata', startHook.metadata);
  // run.startHook: the request with its hook id, without its metadata.
  blob(
    'runStartHook',
    withoutUndefined({
      token: startHook.token,
      hookId,
      tokenRetentionUntil:
        retentionUntil === undefined ? undefined : new Date(retentionUntil),
    })
  );
  return withoutUndefined({
    token: startHook.token,
    hookId,
    retentionUntil,
    // The orphan bound, and the decision record's garbage collection a day
    // after it (nothing reads a decision past the bound).
    until,
    gcAt: until + DAY_MS,
    expired: nowMs > until,
  });
}

/** sha256 of a resume payload's bytes, as `resumeHook()` computes it. */
function resumeDigest(payload: unknown): string {
  const bytes = payload instanceof Uint8Array ? payload : encode(payload);
  return createHash('sha256').update(bytes).digest('hex');
}

/**
 * Validates a create request where no stored state is involved and turns it
 * into the create script's arguments. Every refusal here is a 400 (or the
 * `AttributeValidationError` `validateAttributeChanges` throws); refusals
 * that depend on stored state are the script's.
 */
export function createScriptArgs(input: {
  runId: string;
  /** Whether `runId` was minted by this World for a `run_created`. */
  minted: boolean;
  data: AnyEventRequest;
  params: CreateEventParams | undefined;
  nowMs: number;
  /** `deploymentRouting: 'strict'`: a run created must name one build. */
  strictDeployments?: boolean;
}): CreateScriptArgs {
  const { runId, data, params, nowMs } = input;
  const eventType = data.eventType as string;
  if (!EventTypeSchema.safeParse(eventType).success) {
    throw badRequest(`Unknown event type "${eventType}"`);
  }
  // Throws for a rate_failed request; the other rate refusals come after the
  // fence and the run checks, in the script (rule 25).
  const rate = isRateEventType(eventType)
    ? rateScriptRequest(
        eventType,
        (data as { correlationId?: unknown }).correlationId,
        (data as { eventData?: Data }).eventData
      )
    : undefined;
  if (eventType === 'hook_conflict' || eventType === 'noop') {
    throw badRequest(`${eventType} is written only by the World`);
  }

  const inBand = params?.inBand === true;
  const fenced = inBand && eventType !== 'run_created';
  const expected = params?.expectedSeqInBand;
  if (
    fenced &&
    (expected === undefined || !Number.isSafeInteger(expected) || expected < 0)
  ) {
    throw new WorkflowWorldError(
      `An in-band write to run ${runId} must carry a nonnegative integer expectedSeqInBand`,
      { status: 400 }
    );
  }

  const correlationId = (data as { correlationId?: unknown }).correlationId;
  if (
    correlationId !== undefined &&
    (typeof correlationId !== 'string' || correlationId === '')
  ) {
    throw badRequest('correlationId must be a non-empty string');
  }
  const needsCorrelation =
    eventType.startsWith('step_') ||
    eventType.startsWith('hook_') ||
    eventType.startsWith('wait_');
  if (needsCorrelation && correlationId === undefined) {
    throw badRequest(`${eventType} requires a correlationId`);
  }

  // An in-band write's time is the one its orchestrator chose (rule 12).
  const occurredAtMs = inBand ? msOf(params?.occurredAt) : undefined;
  const createdAt = occurredAtMs ?? nowMs;
  const specVersion = data.specVersion ?? SPEC_VERSION_CURRENT;
  const eventData = (data as { eventData?: Data }).eventData;

  const names: string[] = [];
  const blobs: Uint8Array[] = [];
  const blob = (name: string, value: unknown) => {
    if (value === undefined) return;
    names.push(name);
    blobs.push(encode(value));
  };

  const request: Data = {
    runId,
    type: eventType,
    correlationId,
    createdAt,
    now: nowMs,
    specVersion,
    inBand,
    fenced,
    expectedSeqInBand: fenced ? expected : undefined,
  };
  let storedData: Data | undefined = eventData;

  switch (data.eventType) {
    case 'run_created': {
      const creation = data.eventData as RunCreationData;
      if (!input.minted) {
        const invalid = validateUlidTimestamp(runId, 'wrun_');
        // For a start hook candidate this is its orphan bound: answered
        // first, and permanently, whatever was decided for it.
        if (invalid && creation.startHook) {
          throw admissionRejected(invalid, 'expired');
        }
        if (invalid) throw badRequest(invalid);
      }
      const refusal = deploymentRefusal(
        input.strictDeployments === true,
        creation.deploymentId
      );
      if (refusal) throw badRequest(refusal, 'deployment-invalid');
      request.run = runFields(runId, creation, specVersion, blob);
      if (creation.startHook) {
        request.startHook = startHookRequest(
          runId,
          creation.startHook,
          nowMs,
          blob
        );
      }
      storedData = storedRunCreatedData(runId, creation);
      break;
    }
    case 'run_started': {
      const seed = eventData as Partial<RunCreationData> | undefined;
      const seedRefusal =
        seed?.deploymentId && seed.workflowName && seed.input !== undefined
          ? deploymentRefusal(
              input.strictDeployments === true,
              seed.deploymentId
            )
          : undefined;
      if (seedRefusal) {
        // Never creates the run; a stored run starts as before (the script
        // refuses only when it would have created one).
        request.seedRefusal = seedRefusal;
      } else if (
        seed?.deploymentId &&
        seed.workflowName &&
        seed.input !== undefined
      ) {
        const creation = seed as RunCreationData;
        request.resilient = true;
        request.run = runFields(runId, creation, specVersion, blob);
        if (creation.startHook) {
          request.startHook = startHookRequest(
            runId,
            creation.startHook,
            nowMs,
            blob
          );
        }
        // The run_created a resilient start writes for the run it creates.
        blob(
          'runCreatedData',
          storedRunCreatedData(
            runId,
            withoutUndefined({
              deploymentId: creation.deploymentId,
              workflowName: creation.workflowName,
              input: creation.input,
              executionContext: creation.executionContext,
              attributes: creation.attributes,
              allowReservedAttributes: creation.allowReservedAttributes,
              encryptionPublicKey: creation.encryptionPublicKey,
              startHook: creation.startHook,
            }) as unknown as RunCreationData
          )
        );
      }
      // The creation data bootstraps the resilient path only; the canonical
      // copy lives on run_created.
      storedData = undefined;
      break;
    }
    case 'run_completed':
      blob('output', data.eventData?.output);
      break;
    case 'run_failed':
      blob('error', data.eventData?.error);
      request.errorCode = data.eventData?.errorCode;
      break;
    case 'run_cancelled':
      // Cancelling a start hook candidate admitted without its run releases
      // its start hook.
      if (runId.startsWith('wrun_')) request.startHookId = startHookId(runId);
      break;
    case 'attr_set': {
      const changes = data.eventData.changes as AttributeChange[];
      validateAttributeChanges(changes, {
        allowReservedAttributes:
          data.eventData.allowReservedAttributes === true,
      });
      request.changes = changes;
      request.workflowWriter = data.eventData.writer?.type === 'workflow';
      break;
    }
    case 'step_created':
      request.stepName = data.eventData.stepName;
      blob('input', data.eventData.input);
      break;
    case 'step_started': {
      const lazy = isChildEntityCreationEvent(data);
      request.lazy = lazy;
      if (lazy && eventData) {
        request.stepName = eventData.stepName;
        blob('input', eventData.input);
        // A spec 8 run records the lazy creation as its own step_created,
        // which carries the input; the script picks by the run's spec.
        blob('stepCreatedData', {
          stepName: eventData.stepName,
          input: eventData.input,
        });
        const { input: _input, ...withoutInput } = eventData;
        blob('eventDataWithoutInput', withoutInput);
      }
      break;
    }
    case 'step_completed':
      blob('output', data.eventData.result);
      break;
    case 'step_failed':
      blob('error', data.eventData.error);
      break;
    case 'step_retrying':
      blob('error', data.eventData.error);
      request.retryAfter = msOf(data.eventData.retryAfter);
      break;
    case 'wait_created':
      request.resumeAt = msOf(data.eventData.resumeAt);
      break;
    case 'hook_created': {
      const hook = data.eventData;
      if (typeof hook?.token !== 'string' || hook.token === '') {
        throw badRequest('hook_created requires eventData.token');
      }
      // A run's start hook is created by its admission, never by a
      // hook_created.
      if (isStartHookId(runId, data.correlationId)) {
        throw badRequest(
          `Hook id "${data.correlationId}" is the start Hook of workflow run "${runId}" and is created by its admission`
        );
      }
      const retentionUntil = msOf(hook.tokenRetentionUntil);
      if (
        hook.tokenRetentionUntil !== undefined &&
        (retentionUntil === undefined ||
          retentionUntil > nowMs + HOOK_RETENTION_LIMIT_MS)
      ) {
        throw badRequest(
          `Hook minimum retention cannot exceed ${HOOK_RETENTION_LIMIT_MS / DAY_MS} days in the Redis World.`
        );
      }
      request.token = hook.token;
      request.tokenRetentionUntil = retentionUntil;
      request.isWebhook = hook.isWebhook === true;
      request.isSystem = hook.isSystem === true;
      request.force = hook.force === true;
      blob('metadata', hook.metadata);
      blob('conflictData', { token: hook.token });
      break;
    }
    case 'hook_received': {
      const token = data.eventData?.token;
      request.token = typeof token === 'string' ? token : undefined;
      if (params?.resumeId !== undefined) {
        // hookResumeDedup: the script converges every write of one
        // (runId, resumeId) on the first, by these contents.
        if (typeof params.resumeId !== 'string' || params.resumeId === '') {
          throw badRequest('resumeId must be a non-empty string');
        }
        const digest = resumeDigest(data.eventData?.payload);
        if (
          params.resumePayloadDigest !== undefined &&
          params.resumePayloadDigest !== digest
        ) {
          throw new WorkflowWorldError(
            'Hook resume digest does not match its payload',
            { status: 422 }
          );
        }
        request.resumeId = params.resumeId;
        request.resumeDigest = digest;
      }
      break;
    }
    default:
      break;
  }
  if (rate) {
    // A rate event stores no blob: the script records the eventData it
    // commits in the event's meta.
    request.rate = rate;
    storedData = undefined;
  }

  blob('eventData', storedData);
  const sent = joinBlobs(names, blobs);
  request.blobs = sent.names;
  request.joins = sent.joins;
  return {
    request: withoutUndefined(request) as CreateScriptArgs['request'],
    blobs: sent.blobs,
    echo: sent.echo,
  };
}

/**
 * The events an `events.createBatch` takes: the step and wait events the
 * pinned runtime batches (a suspension's creations, the spec 8 born-running
 * pair, run-ahead's step outcomes). Every other event, rate events included
 * (`rateEventsInBatch` is not declared), is written with `events.create`,
 * and a batch holding one is refused whole.
 */
export const BATCH_EVENT_TYPES: ReadonlySet<string> = new Set([
  'step_created',
  'step_started',
  'step_completed',
  'step_failed',
  'step_retrying',
  'wait_created',
  'wait_completed',
]);

/**
 * Events in one batch. The runtime sends at most 64 (world-vercel takes
 * 100). There is no byte bound: a batch stores the bytes its single writes
 * would store, and a spec 8 suspension sends up to 16 creations of any
 * size, so a byte bound would refuse a fan-out that single writes accept.
 */
export const MAX_BATCH_EVENTS = 100;

/** The batch script's request (ARGV[2], JSON) and every item's blobs. */
export interface BatchScriptArgs {
  request: Record<string, unknown> & { items: Record<string, unknown>[] };
  /** Every item's blobs, in item order: ARGV[3..]. */
  blobs: Uint8Array[];
  /** Per item, its blobs by reply index less one (as `CreateScriptArgs`). */
  echo: Uint8Array[][];
}

/**
 * Builds a batch as the single writes it stands for: each item through
 * `createScriptArgs` with the batch's fence and its own time, so a batched
 * item is the request its single create would send. Refuses a malformed or
 * unsupported batch whole (400), before anything reaches Redis; the checks
 * that need the run (its spec, a repeated entity below spec 9) are the
 * script's, also before any write.
 */
export function batchScriptArgs(input: {
  runId: string;
  events: readonly BatchEventRequest[];
  params: CreateEventBatchParams | undefined;
  nowMs: number;
  strictDeployments?: boolean;
}): BatchScriptArgs {
  const { runId, events, params, nowMs } = input;
  if (typeof runId !== 'string' || runId === '') {
    throw badRequest('runId is required for an event batch');
  }
  if (!Array.isArray(events) || events.length === 0) {
    throw badRequest('An event batch needs at least one event');
  }
  if (events.length > MAX_BATCH_EVENTS) {
    throw badRequest(
      `An event batch holds at most ${MAX_BATCH_EVENTS} events, not ${events.length}`,
      'batch-too-large'
    );
  }
  const inBand = params?.inBand === true;
  const items: Record<string, unknown>[] = [];
  const blobs: Uint8Array[] = [];
  const echo: Uint8Array[][] = [];
  const created = new Set<string>();
  for (const item of events) {
    const data = item?.event as AnyEventRequest | undefined;
    const eventType = data?.eventType as string | undefined;
    if (typeof eventType !== 'string' || !BATCH_EVENT_TYPES.has(eventType)) {
      throw badRequest(
        `${String(eventType)} is not accepted in an event batch; write it with events.create`,
        'batch-event-unsupported'
      );
    }
    const correlationId = (data as { correlationId?: unknown }).correlationId;
    if (eventType === 'step_created' && typeof correlationId === 'string') {
      created.add(correlationId);
    }
    // The born-running pair: the step's input rides its step_created.
    if (
      eventType === 'step_started' &&
      typeof correlationId === 'string' &&
      created.has(correlationId) &&
      isChildEntityCreationEvent(data as AnyEventRequest)
    ) {
      throw badRequest(
        `The step_started of step "${correlationId}" follows its step_created in this batch and carries the step's input; the input rides the step_created`,
        'batch-entity-repeated'
      );
    }
    const args = createScriptArgs({
      runId,
      minted: false,
      data: data as AnyEventRequest,
      params: {
        ...(inBand && {
          inBand: true,
          expectedSeqInBand: params?.expectedSeqInBand,
        }),
        ...(item.occurredAt !== undefined && { occurredAt: item.occurredAt }),
      } as CreateEventParams,
      nowMs,
      strictDeployments: input.strictDeployments,
    });
    // Its blobs follow the items before it: ARGV[2 + base + i].
    items.push({ ...args.request, base: blobs.length });
    blobs.push(...args.blobs);
    echo.push(args.echo);
  }
  return {
    request: {
      runId,
      now: nowMs,
      inBand,
      fenced: inBand,
      ...(inBand && { expectedSeqInBand: params?.expectedSeqInBand }),
      items,
    },
    blobs,
    echo,
  };
}
