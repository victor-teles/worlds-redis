import {
  assertRateLimitKeyAllowed,
  isRateEventType,
  MAX_RATE_PERIOD_MS,
  MAX_RATE_WAIT_MS,
  RATE_GRACE_FLOOR_MS,
  RATE_GRACE_MAX_DOUBLING,
  RATE_GRACE_MAX_MS,
  RATE_GRACE_PERIOD_SHARE,
  RATE_MAX_LATE_WAKES,
  rateLimitIntervalUs,
  rateLimitToleranceUs,
  SPEC_VERSION_RATE_LIMITS,
  validateRateLimitCall,
} from '@workflow/world';
import { badRequest } from '../errors.js';

type Data = Record<string, unknown>;

/**
 * The constants the rate handlers decide with (`LUA_RATE` takes the grace
 * ones too), read from `@workflow/world` so Lua restates none.
 */
export const RATE_SCRIPT_CONSTANTS = {
  minSpec: SPEC_VERSION_RATE_LIMITS,
  maxWaitMs: MAX_RATE_WAIT_MS,
  maxLateWakes: RATE_MAX_LATE_WAKES,
  graceFloorMs: RATE_GRACE_FLOOR_MS,
  gracePeriodShare: RATE_GRACE_PERIOD_SHARE,
  graceMaxMs: RATE_GRACE_MAX_MS,
  graceMaxDoubling: RATE_GRACE_MAX_DOUBLING,
  // `decideRateLimit` narrows its deadline by it.
  maxSafeInteger: Number.MAX_SAFE_INTEGER,
  // A key's `tat` expires this long after it passes: garbage collection
  // only, an elapsed `tat` decides as an absent one.
  keyTtlMs: MAX_RATE_PERIOD_MS,
};

/** The request's 400 text, or undefined when `check` passes. */
function refusalOf(check: () => void): string | undefined {
  try {
    check();
    return undefined;
  } catch (error) {
    return (error as Error).message;
  }
}

/**
 * Turns a rate request into the create script's `req.rate`.
 *
 * Throws only for a `rate_failed` request (a client never writes one,
 * rule 25). Every other request-shape refusal comes after the fence and the
 * run-state checks, so it is returned as `invalid` for the script to report
 * at that point. Returns undefined for any other event type.
 */
export function rateScriptRequest(
  eventType: string,
  correlationId: unknown,
  eventData: Data | undefined
): Data | undefined {
  if (eventType === 'rate_failed') {
    throw badRequest('rate_failed is written only by the World');
  }
  if (eventType !== 'rate_created' && eventType !== 'rate_acquired') {
    return undefined;
  }
  const data = eventData ?? {};
  const missingCorrelation =
    typeof correlationId !== 'string'
      ? `${eventType} requires a correlationId`
      : undefined;

  if (eventType === 'rate_acquired') {
    const createdSlot = data.createdSlot;
    const invalid =
      missingCorrelation ??
      (typeof createdSlot !== 'number' ||
      !Number.isSafeInteger(createdSlot) ||
      createdSlot < 1
        ? 'rate_acquired requires eventData.createdSlot as a positive integer'
        : undefined);
    return invalid
      ? { invalid, c: RATE_SCRIPT_CONSTANTS }
      : { createdSlot, c: RATE_SCRIPT_CONSTANTS };
  }

  // Recorded with a burst only above 1, so a call reserved again keeps it.
  const call = {
    key: data.key,
    limit: data.limit,
    periodMs: data.periodMs,
    ...(typeof data.burst === 'number' &&
      data.burst > 1 && { burst: data.burst }),
  } as Parameters<typeof validateRateLimitCall>[0];
  const requestedMs = new Date(
    data.expiresAt as string | number | Date
  ).getTime();
  const invalid =
    missingCorrelation ??
    refusalOf(() =>
      assertRateLimitKeyAllowed(
        call.key,
        data.allowReservedKey as boolean | undefined
      )
    ) ??
    // The burst as sent, so a 0 or a fraction is refused rather than read
    // as no burst.
    refusalOf(() =>
      validateRateLimitCall({
        ...call,
        ...(data.burst !== undefined && { burst: data.burst as number }),
      })
    ) ??
    (Number.isFinite(requestedMs)
      ? undefined
      : 'rate_created requires expiresAt as a date');
  if (invalid) return { invalid, c: RATE_SCRIPT_CONSTANTS };
  return {
    call: {
      ...call,
      expiresAtMs: requestedMs,
      ...(typeof data.creatorMessageId === 'string' && {
        creatorMessageId: data.creatorMessageId,
      }),
      intervalUs: rateLimitIntervalUs(call),
      toleranceUs: rateLimitToleranceUs(call),
    },
    c: RATE_SCRIPT_CONSTANTS,
  };
}

const RATE_DATE_FIELDS = ['expiresAt', 'acquireAt'] as const;

/**
 * A stored rate event's eventData as the contract types it: the script
 * records `expiresAt` and `acquireAt` as epoch milliseconds; they read back
 * as `Date` (rule 28). Other event types pass through.
 */
export function rateEventDataOf(
  eventType: string,
  eventData: Data | undefined
): Data | undefined {
  if (!eventData || !isRateEventType(eventType)) return eventData;
  const out = { ...eventData };
  for (const field of RATE_DATE_FIELDS) {
    if (typeof out[field] === 'number') out[field] = new Date(out[field]);
  }
  return out;
}
