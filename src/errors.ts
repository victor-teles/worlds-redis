import {
  EntityConflictError,
  HookConflictError,
  HookForceClaimedError,
  HookNotFoundError,
  InBandSupersededError,
  RunExpiredError,
  RunNotSupportedError,
  TooEarlyError,
  WorkflowRunNotFoundError,
  WorkflowWorldError,
} from '@workflow/errors';
import { AttributeValidationError } from '@workflow/world';

/** ioredis errors can contain the entire command, including user data. */
export class UnknownWriteError extends WorkflowWorldError {
  constructor(operation: string) {
    super(`Redis write outcome unknown for ${operation}`, {
      code: 'REDIS_WRITE_OUTCOME_UNKNOWN',
    });
  }
}

/**
 * Error codes a Lua script may return in an `{ 'err', code, message,
 * extrasJson }` reply. Each maps to one `@workflow/errors` class.
 */
export type ScriptErrorCode =
  | 'in-band-superseded'
  | 'bad-request'
  | 'conflict'
  | 'run-not-found'
  | 'run-expired'
  | 'run-not-supported'
  | 'too-early'
  | 'hook-not-found'
  | 'hook-force-claimed'
  | 'hook-conflict'
  | 'world-error'
  | 'attribute-invalid';

interface Extras {
  status?: number;
  code?: string;
  seq?: number;
  seqInBand?: number;
  runId?: string;
  runStatus?: string;
  retryAfter?: number;
  token?: string;
  claimedByRunId?: string;
  claimedByHookId?: string;
  conflictingRunId?: string;
  kind?: 'start';
  runSpecVersion?: number;
  worldSpecVersion?: number;
  reason?: string;
}

/** Maps a script's error reply to the error class the contract names. */
export function scriptError(
  code: string,
  message: string,
  extras: Record<string, unknown>
): Error {
  const x = extras as Extras;
  switch (code as ScriptErrorCode) {
    case 'in-band-superseded':
      return new InBandSupersededError(message, {
        seq: x.seq,
        seqInBand: x.seqInBand,
      });
    case 'bad-request':
      return new WorkflowWorldError(message, { status: 400, code: x.code });
    case 'conflict':
      return new EntityConflictError(message, { code: x.code });
    case 'run-not-found':
      return new WorkflowRunNotFoundError(x.runId ?? message);
    case 'run-expired':
      return new RunExpiredError(message, x.runId, x.runStatus);
    case 'run-not-supported':
      return new RunNotSupportedError(
        x.runSpecVersion ?? 0,
        x.worldSpecVersion ?? 0
      );
    case 'too-early':
      return new TooEarlyError(message, { retryAfter: x.retryAfter });
    case 'hook-not-found':
      return new HookNotFoundError(x.token ?? message);
    case 'hook-force-claimed':
      return new HookForceClaimedError(
        x.token ?? '',
        x.claimedByRunId ?? '',
        x.claimedByHookId
      );
    case 'hook-conflict':
      return new HookConflictError(x.token ?? '', x.conflictingRunId, {
        ...(x.kind ? { kind: x.kind } : {}),
      });
    case 'attribute-invalid':
      return new AttributeValidationError(message);
    case 'world-error':
      return new WorkflowWorldError(message, {
        status: x.status,
        code: x.code,
        ...(x.reason ? { reason: x.reason } : {}),
      });
    default:
      return new Error(`Unknown script error ${code}: ${message}`);
  }
}

/** A 400 raised in Node, before any script runs. */
export function badRequest(message: string, code?: string): WorkflowWorldError {
  return new WorkflowWorldError(message, {
    status: 400,
    ...(code ? { code } : {}),
  });
}

/**
 * A refused batch item's `{ status, error, message }`: the status and code
 * of the error its single create throws (`scriptError`), for the classes
 * that carry neither. A step or wait not found (a status-less
 * `WorkflowWorldError` on the single path) is answered 404.
 */
export function batchItemRefusal(error: unknown): {
  status: number;
  error: string;
  message: string;
} {
  const e = error as Error & { status?: unknown; code?: unknown };
  const [status, code] = refusalStatus(e);
  return {
    status: typeof e.status === 'number' ? e.status : status,
    error: typeof e.code === 'string' ? e.code : code,
    message: e.message,
  };
}

function refusalStatus(error: Error): [status: number, code: string] {
  if (EntityConflictError.is(error)) return [409, 'conflict'];
  if (TooEarlyError.is(error)) return [425, 'too-early'];
  if (WorkflowRunNotFoundError.is(error)) return [404, 'run-not-found'];
  if (HookNotFoundError.is(error)) return [404, 'hook-not-found'];
  if (WorkflowWorldError.is(error)) return [404, 'not-found'];
  return [500, 'world-error'];
}
