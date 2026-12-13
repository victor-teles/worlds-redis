import { WorkflowWorldError } from '@workflow/errors';
import type {
  AnyEventRequest,
  CreateEventParams,
  Event,
  EventListResponse,
  EventResult,
  EventsResolveData,
  ListEventsByCorrelationIdParams,
  ListEventsParams,
  PaginatedResponse,
  Storage,
} from '@workflow/world';
import {
  eventIdToSlot,
  getMaxEventsForRun,
  getMaxEventsPerRun,
  IN_BAND_SEQ_AT_RUN_CREATION,
  slotToEventId,
  stripEventDataRefs,
} from '@workflow/world';
import { monotonicFactory } from 'ulid';
import { decodeOptional } from '../codec.js';
import type { WorldContext } from '../context.js';
import { badRequest } from '../errors.js';
import { CREATE_EVENT_SOURCE } from '../lua/events.js';
import {
  evalScriptBuffer,
  luaScript,
  unwrapReply,
  writeOnce,
} from '../redis.js';
import {
  decodeHook,
  decodeRun,
  decodeStep,
  decodeWait,
  echoed,
  fieldsOf,
} from './entities.js';
import { createScriptArgs } from './event-request.js';
import { rateEventDataOf } from './rate.js';

const CREATE_EVENT = luaScript('events.create', ...CREATE_EVENT_SOURCE);

/** Events per `HMGET` when reading a range of slots. */
const READ_CHUNK = 1000;
/** Events in a `sinceCursor` delta page (the runtime follows `hasMore`). */
const SINCE_CURSOR_PAGE = 100;
const LIST_BY_CORRELATION_LIMIT = 100;

/** Event meta as the create script stores it (`lua/events.ts`). */
interface StoredEventMeta {
  type: string;
  correlationId?: string;
  createdAt: number;
  specVersion?: number;
  resumeId?: string;
  /** eventData fields the World decided, merged over the stored blob. */
  x?: Record<string, unknown>;
}

/**
 * The single read path for events: `create` returns its event through it
 * and every read lists through it, so the two agree by construction
 * (rule 5).
 */
export function decodeStoredEvent(
  runId: string,
  slot: number,
  meta: string | Buffer,
  data: Uint8Array | null | undefined
): Event {
  const m = JSON.parse(meta.toString()) as StoredEventMeta;
  const stored = decodeOptional<Record<string, unknown>>(data);
  // A rate event's dates are stored as ms and read back as Date; its
  // `meta.rate` is never exposed.
  const eventData = rateEventDataOf(
    m.type,
    m.x && Object.keys(m.x).length > 0 ? { ...stored, ...m.x } : stored
  );
  return {
    runId,
    eventId: slotToEventId(slot),
    eventType: m.type,
    ...(m.correlationId !== undefined && { correlationId: m.correlationId }),
    createdAt: new Date(m.createdAt),
    ...(m.specVersion !== undefined && { specVersion: m.specVersion }),
    ...(m.resumeId !== undefined && { resumeId: m.resumeId }),
    ...(eventData !== undefined && { eventData }),
  } as Event;
}

// Process-wide, so run ids minted by every World instance in the process
// stay monotonic.
const ULID_FACTORY = Symbol.for('better-world-redis.ulid-factory.v1');

function mintRunId(): string {
  const scope = globalThis as unknown as Record<symbol, () => string>;
  scope[ULID_FACTORY] ??= monotonicFactory();
  return `wrun_${scope[ULID_FACTORY]()}`;
}

/** An events cursor is the raw id of the last event returned (exclusive). */
function cursorSlot(cursor: string | null | undefined): number | undefined {
  if (cursor === undefined || cursor === null || cursor === '') {
    return undefined;
  }
  const id = cursor.startsWith('key:') ? cursor.slice('key:'.length) : cursor;
  const slot = eventIdToSlot(id);
  if (slot === null) throw badRequest(`Invalid events cursor "${cursor}"`);
  return slot;
}

interface LogPage {
  data: Event[];
  cursor: string | null;
  hasMore: boolean;
}

export type RedisEventsStorage = Storage['events'];

export function createEventsStorage(ctx: WorldContext): RedisEventsStorage {
  const { keys, redis } = ctx;

  /** The events in `slots`, in the given order; every slot must exist. */
  async function readSlots(runId: string, slots: number[]): Promise<Event[]> {
    if (slots.length === 0) return [];
    const pipeline = redis.pipeline();
    const chunks: number[][] = [];
    for (let i = 0; i < slots.length; i += READ_CHUNK) {
      const chunk = slots.slice(i, i + READ_CHUNK);
      chunks.push(chunk);
      const fields = chunk.map(String);
      pipeline.hmgetBuffer(keys.events(runId), ...fields);
      pipeline.hmgetBuffer(keys.eventData(runId), ...fields);
    }
    const replies = (await pipeline.exec()) ?? [];
    const events: Event[] = [];
    chunks.forEach((chunk, c) => {
      const [metaError, metas] = replies[2 * c] ?? [];
      const [dataError, datas] = replies[2 * c + 1] ?? [];
      if (metaError) throw metaError;
      if (dataError) throw dataError;
      chunk.forEach((slot, i) => {
        const meta = (metas as (Buffer | null)[])[i];
        if (!meta) {
          throw new WorkflowWorldError(
            `Event ${slotToEventId(slot)} of run ${runId} is missing`
          );
        }
        events.push(
          decodeStoredEvent(runId, slot, meta, (datas as (Buffer | null)[])[i])
        );
      });
    });
    return events;
  }

  /**
   * One page of a run's log in slot order. Slots are dense and committed
   * with `seq`, so the page is the slot range the cursor and `seq` bound.
   */
  async function page(
    runId: string,
    options: {
      cursor?: string | null;
      limit: number;
      sortOrder?: 'asc' | 'desc';
      seq?: number;
    },
    resolveData: EventsResolveData
  ): Promise<LogPage> {
    const seq =
      options.seq ?? Number((await redis.hget(keys.run(runId), 'seq')) ?? 0);
    const after = cursorSlot(options.cursor);
    const limit = Math.max(1, options.limit);
    const slots: number[] = [];
    let hasMore: boolean;
    if (options.sortOrder === 'desc') {
      const from = Math.min(after === undefined ? seq : after - 1, seq);
      const to = Math.max(1, from - limit + 1);
      for (let slot = from; slot >= to; slot--) slots.push(slot);
      hasMore = to > 1 && from >= 1;
    } else {
      const from = (after ?? 0) + 1;
      const to = Math.min(seq, from + limit - 1);
      for (let slot = from; slot <= to; slot++) slots.push(slot);
      hasMore = to < seq;
    }
    const data = (await readSlots(runId, slots)).map((event) =>
      stripEventDataRefs(event, resolveData)
    );
    return { data, cursor: data.at(-1)?.eventId ?? null, hasMore };
  }

  /**
   * What a create reports beside its event: the `sinceCursor` delta, else
   * `run_started`'s preload, else the skipped-slot report (rules 3 and 4).
   */
  async function logReport(
    runId: string,
    data: AnyEventRequest,
    params: CreateEventParams | undefined,
    committedSlot: number,
    started: boolean
  ): Promise<
    { events: Event[]; cursor: string | null; hasMore: boolean } | undefined
  > {
    const resolveData = params?.resolveData ?? 'all';
    if (typeof params?.sinceCursor === 'string') {
      const delta = await page(
        runId,
        { cursor: params.sinceCursor, limit: SINCE_CURSOR_PAGE },
        resolveData
      );
      return {
        events: delta.data,
        cursor: delta.cursor,
        hasMore: delta.hasMore,
      };
    }
    if (data.eventType === 'run_started' && started && !params?.skipPreload) {
      const preload = await page(
        runId,
        { limit: getMaxEventsPerRun() },
        resolveData
      );
      return {
        events: preload.data,
        cursor: preload.cursor,
        hasMore: preload.hasMore,
      };
    }
    const asked = params?.eventCount;
    if (asked === undefined || asked < 0 || committedSlot <= asked + 1) {
      return undefined;
    }
    const skippedCount = committedSlot - asked - 1;
    const shown = Math.min(skippedCount, getMaxEventsPerRun());
    const slots = Array.from({ length: shown }, (_, i) => asked + 1 + i);
    const events = (await readSlots(runId, slots)).map((event) =>
      stripEventDataRefs(event, resolveData)
    );
    return { events, cursor: null, hasMore: shown < skippedCount };
  }

  async function create(
    runIdArg: string | null,
    data: AnyEventRequest,
    params?: CreateEventParams
  ): Promise<EventResult> {
    const minted =
      data.eventType === 'run_created' &&
      (runIdArg === null || runIdArg === '');
    if (!minted && !runIdArg) {
      throw badRequest('runId is required for events other than run_created');
    }
    const runId = minted ? mintRunId() : (runIdArg as string);
    const args = createScriptArgs({
      runId,
      minted,
      data,
      params,
      nowMs: ctx.now(),
    });
    const reply = unwrapReply(
      CREATE_EVENT,
      await writeOnce(
        CREATE_EVENT.name,
        evalScriptBuffer(
          redis,
          CREATE_EVENT,
          [],
          [keys.prefix, JSON.stringify(args.request), ...args.blobs]
        )
      )
    );
    const { echo } = args;
    const [
      slot,
      meta,
      stored,
      allocated,
      runFlat,
      stepFlat,
      hookFlat,
      waitFlat,
      stepCreated,
    ] = reply as [
      number,
      Buffer,
      Buffer | number,
      number,
      unknown,
      unknown,
      unknown,
      unknown,
      number,
    ];
    const resolveData = params?.resolveData ?? 'all';
    const correlationId = (data as { correlationId?: string }).correlationId;
    // The event through the single read path, from the bytes stored: the
    // script replies the data's blob index when they are bytes Node sent.
    const event =
      slot > 0
        ? decodeStoredEvent(runId, slot, meta, echoed(stored, echo) as Buffer)
        : undefined;
    const runFields = fieldsOf(runFlat, echo);
    const stepFields = fieldsOf(stepFlat, echo);
    const hookFields = fieldsOf(hookFlat, echo);
    const waitFields = fieldsOf(waitFlat, echo);
    const run = runFields && decodeRun(runId, runFields);
    const result: Record<string, unknown> = {
      ...(event && { event: stripEventDataRefs(event, resolveData) }),
      ...(run && { run, maxEvents: getMaxEventsForRun(run) }),
      ...(stepFields &&
        correlationId && {
          step: decodeStep(runId, correlationId, stepFields),
        }),
      ...(hookFields &&
        correlationId && {
          hook: decodeHook(runId, correlationId, hookFields),
        }),
      ...(waitFields &&
        correlationId && {
          wait: decodeWait(runId, correlationId, waitFields),
        }),
      ...(stepCreated === 1 && { stepCreated: true }),
      ...(params?.inBand === true && { allocated }),
    };
    const report = await logReport(
      runId,
      data,
      params,
      slot,
      run !== undefined && run.status === 'running'
    );
    return { ...result, ...report } as EventResult;
  }

  async function list(params: ListEventsParams): Promise<EventListResponse> {
    // The counts are read before the page, so a load that follows its cursor
    // to the end sees every write they stand for (rule 14).
    const [seqRaw, seqInBandRaw, executionContext] = await redis.hmgetBuffer(
      keys.run(params.runId),
      'seq',
      'seqInBand',
      'executionContext'
    );
    const seq = seqRaw ? Number(seqRaw.toString()) : 0;
    const seqInBand = seqInBandRaw
      ? Number(seqInBandRaw.toString())
      : IN_BAND_SEQ_AT_RUN_CREATION;
    const result = await page(
      params.runId,
      {
        cursor: params.pagination?.cursor,
        limit: params.pagination?.limit ?? getMaxEventsPerRun(),
        sortOrder: params.pagination?.sortOrder ?? 'asc',
        seq,
      },
      params.resolveData ?? 'all'
    );
    return {
      ...result,
      snapshot: { seq, seqInBand },
      ...(seqRaw && {
        maxEvents: getMaxEventsForRun({
          executionContext: decodeOptional(executionContext),
        }),
      }),
    };
  }

  async function listByCorrelationId(
    params: ListEventsByCorrelationIdParams
  ): Promise<PaginatedResponse<Event>> {
    const limit = Math.max(
      1,
      params.pagination?.limit ?? LIST_BY_CORRELATION_LIMIT
    );
    const desc = params.pagination?.sortOrder === 'desc';
    const after = cursorSlot(params.pagination?.cursor);
    const all = (
      await redis.lrange(
        keys.correlation(params.runId, params.correlationId),
        0,
        -1
      )
    ).map(Number);
    const ordered = desc ? all.reverse() : all;
    const remaining =
      after === undefined
        ? ordered
        : ordered.filter((slot) => (desc ? slot < after : slot > after));
    const slots = remaining.slice(0, limit);
    const data = (await readSlots(params.runId, slots)).map((event) =>
      stripEventDataRefs(event, params.resolveData ?? 'all')
    );
    return {
      data,
      cursor: data.at(-1)?.eventId ?? null,
      hasMore: remaining.length > limit,
    };
  }

  return {
    create: create as RedisEventsStorage['create'],
    async get(runId, eventId, params) {
      const slot = eventIdToSlot(eventId);
      const [meta, data] =
        slot === null
          ? [null, null]
          : await redis
              .pipeline()
              .hgetBuffer(keys.events(runId), String(slot))
              .hgetBuffer(keys.eventData(runId), String(slot))
              .exec()
              .then((replies) =>
                (replies ?? []).map(([error, value]) => {
                  if (error) throw error;
                  return value as Buffer | null;
                })
              );
      if (slot === null || !meta) {
        throw new WorkflowWorldError(`Event not found: ${eventId}`);
      }
      return stripEventDataRefs(
        decodeStoredEvent(runId, slot, meta, data),
        params?.resolveData ?? 'all'
      );
    },
    list,
    listByCorrelationId,
  };
}
