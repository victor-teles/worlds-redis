import { WorkflowWorldError } from '@workflow/errors';
import type {
  AnyEventRequest,
  BatchEventItemResult,
  BatchEventRequest,
  CreateEventBatchParams,
  CreateEventParams,
  Event,
  EventBatchResult,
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
import { badRequest, batchItemRefusal } from '../errors.js';
import { CREATE_EVENT_BATCH_SOURCE } from '../lua/event-batch.js';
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
import { batchScriptArgs, createScriptArgs } from './event-request.js';
import { rateEventDataOf } from './rate.js';

const CREATE_EVENT = luaScript('events.create', ...CREATE_EVENT_SOURCE);
const CREATE_EVENT_BATCH = luaScript(
  'events.createBatch',
  ...CREATE_EVENT_BATCH_SOURCE
);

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
 *
 * `expired`: the run's payloads expired (`lua/retention.ts`). The stored
 * eventData is ignored, deleted or not yet: the event keeps its meta and
 * the fields the World decided (`x`), as a purged event reads in the
 * Postgres World. An event whose eventData held nothing else has none.
 */
export function decodeStoredEvent(
  runId: string,
  slot: number,
  meta: string | Buffer,
  data: Uint8Array | null | undefined,
  expired = false
): Event {
  const m = JSON.parse(meta.toString()) as StoredEventMeta;
  const stored = expired
    ? undefined
    : decodeOptional<Record<string, unknown>>(data);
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
  expiredAt: Buffer | null;
  data: Event[];
  cursor: string | null;
  hasMore: boolean;
}

export type RedisEventsStorage = Storage['events'];

export function createEventsStorage(ctx: WorldContext): RedisEventsStorage {
  const { keys, redis } = ctx;

  /**
   * The events in `slots`, in the given order; every slot must exist. The
   * run's expiry is read after every payload: expiry is never undone, so a
   * payload read before an unset answer was readable when it was read.
   */
  async function readSlots(runId: string, slots: number[]) {
    const pipeline = redis.pipeline();
    const chunks: number[][] = [];
    for (let i = 0; i < slots.length; i += READ_CHUNK) {
      const chunk = slots.slice(i, i + READ_CHUNK);
      chunks.push(chunk);
      const fields = chunk.map(String);
      pipeline.hmgetBuffer(keys.events(runId), ...fields);
      pipeline.hmgetBuffer(keys.eventData(runId), ...fields);
    }
    pipeline.hgetBuffer(keys.run(runId), 'expiredAt');
    const replies = (await pipeline.exec()) ?? [];
    const [expiredError, expiredReply] = replies[2 * chunks.length] ?? [];
    if (expiredError) throw expiredError;
    const expiredAt = expiredReply as Buffer | null;
    const expired = expiredAt !== null;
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
          decodeStoredEvent(
            runId,
            slot,
            meta,
            (datas as (Buffer | null)[])[i],
            expired
          )
        );
      });
    });
    return { events, expiredAt };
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
    const { events, expiredAt } = await readSlots(runId, slots);
    const data = events.map((event) => stripEventDataRefs(event, resolveData));
    return { data, expiredAt, cursor: data.at(-1)?.eventId ?? null, hasMore };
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
  ): Promise<LogPage | undefined> {
    const resolveData = params?.resolveData ?? 'all';
    if (typeof params?.sinceCursor === 'string') {
      return page(
        runId,
        { cursor: params.sinceCursor, limit: SINCE_CURSOR_PAGE },
        resolveData
      );
    }
    if (data.eventType === 'run_started' && started && !params?.skipPreload) {
      return page(runId, { limit: getMaxEventsPerRun() }, resolveData);
    }
    return skippedReport(runId, params?.eventCount, committedSlot, resolveData);
  }

  /**
   * The skipped-slot report of a write decided from position `asked` whose
   * first position is `committedSlot`: the events in the slots between.
   */
  async function skippedReport(
    runId: string,
    asked: number | undefined,
    committedSlot: number,
    resolveData: EventsResolveData
  ): Promise<LogPage | undefined> {
    if (asked === undefined || asked < 0 || committedSlot <= asked + 1) {
      return undefined;
    }
    const skippedCount = committedSlot - asked - 1;
    const shown = Math.min(skippedCount, getMaxEventsPerRun());
    const slots = Array.from({ length: shown }, (_, i) => asked + 1 + i);
    const { events, expiredAt } = await readSlots(runId, slots);
    const skipped = events.map((event) =>
      stripEventDataRefs(event, resolveData)
    );
    return {
      data: skipped,
      expiredAt,
      cursor: null,
      hasMore: shown < skippedCount,
    };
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
      strictDeployments: ctx.config.deploymentRouting === 'strict',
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
    // A concurrent finish can expire the run after the write and before
    // the preload or delta. Its final expiry read fences the whole reply.
    const runFields = fieldsOf(runFlat, echo);
    const stepFields = fieldsOf(stepFlat, echo);
    const hookFields = fieldsOf(hookFlat, echo);
    const waitFields = fieldsOf(waitFlat, echo);
    const report = await logReport(
      runId,
      data,
      params,
      slot,
      runFields?.status?.toString() === 'running'
    );
    if (report?.expiredAt) {
      if (runFields) runFields.expiredAt = report.expiredAt;
      if (hookFields) delete hookFields.metadata;
    }
    // The event through the single read path, from the bytes stored: the
    // script replies the data's blob index when they are bytes Node sent.
    const event =
      slot > 0
        ? decodeStoredEvent(
            runId,
            slot,
            meta,
            echoed(stored, echo) as Buffer,
            !!report?.expiredAt
          )
        : undefined;
    const run = runFields && decodeRun(runId, runFields);
    const result: Record<string, unknown> = {
      ...(report && {
        events: report.data,
        cursor: report.cursor,
        hasMore: report.hasMore,
      }),
      ...(event && { event: stripEventDataRefs(event, resolveData) }),
      ...(run && { run, maxEvents: getMaxEventsForRun(run) }),
      ...(stepFields &&
        correlationId && {
          step: decodeStep(
            runId,
            correlationId,
            stepFields,
            !!report?.expiredAt
          ),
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
    return result as EventResult;
  }

  /**
   * `events.createBatch`: the items as their single creates, under one
   * fence check, in one script (`lua/event-batch.ts`). Each item is
   * answered as its single create would be; a refused item wrote nothing,
   * and an item behind a refused item of the same entity is refused too.
   * Like `create`, it never resends: a lost reply is `UnknownWriteError`.
   */
  async function createBatch(
    runId: string,
    events: BatchEventRequest[],
    params?: CreateEventBatchParams
  ): Promise<EventBatchResult> {
    const args = batchScriptArgs({
      runId,
      events,
      params,
      nowMs: ctx.now(),
      strictDeployments: ctx.config.deploymentRouting === 'strict',
    });
    const [seqBefore, items] = unwrapReply(
      CREATE_EVENT_BATCH,
      await writeOnce(
        CREATE_EVENT_BATCH.name,
        evalScriptBuffer(
          redis,
          CREATE_EVENT_BATCH,
          [],
          [keys.prefix, JSON.stringify(args.request), ...args.blobs]
        )
      )
    ) as [number, unknown[]];
    const resolveData = params?.resolveData ?? 'all';
    // The block starts right after the slots taken before the script ran.
    const report = await skippedReport(
      runId,
      params?.eventCount,
      seqBefore + 1,
      resolveData
    );
    const expired = !!report?.expiredAt;
    let allocated = 0;
    const results = items.map((raw, i): BatchEventItemResult => {
      let reply: unknown[];
      try {
        reply = unwrapReply(CREATE_EVENT_BATCH, raw);
      } catch (error) {
        return batchItemRefusal(error) as BatchEventItemResult;
      }
      const echo = args.echo[i] as Uint8Array[];
      const [slot, meta, stored, itemAllocated, , stepFlat, , waitFlat] =
        reply as [number, Buffer, Buffer | number, number, ...unknown[]];
      allocated += itemAllocated;
      const { correlationId } = (events[i] as BatchEventRequest).event as {
        correlationId: string;
      };
      const event = decodeStoredEvent(
        runId,
        slot,
        meta,
        echoed(stored, echo) as Buffer,
        expired
      );
      const stepFields = fieldsOf(stepFlat, echo);
      const waitFields = fieldsOf(waitFlat, echo);
      return {
        status: 200,
        event: stripEventDataRefs(event, resolveData),
        ...(stepFields && {
          step: decodeStep(runId, correlationId, stepFields, expired),
        }),
        ...(waitFields && {
          wait: decodeWait(runId, correlationId, waitFields),
        }),
      };
    });
    return {
      results,
      ...(report && { events: report.data, hasMore: report.hasMore }),
      ...(params?.inBand === true && { allocated }),
    };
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
      data: result.data,
      cursor: result.cursor,
      hasMore: result.hasMore,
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
    const data = (await readSlots(params.runId, slots)).events.map((event) =>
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
    createBatch,
    async get(runId, eventId, params) {
      const slot = eventIdToSlot(eventId);
      // The run's expiry after the payload, as in readSlots().
      const [meta, data, expired] =
        slot === null
          ? [null, null, 0]
          : await redis
              .pipeline()
              .hgetBuffer(keys.events(runId), String(slot))
              .hgetBuffer(keys.eventData(runId), String(slot))
              .hexists(keys.run(runId), 'expiredAt')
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
        decodeStoredEvent(runId, slot, meta, data, Number(expired) === 1),
        params?.resolveData ?? 'all'
      );
    },
    list,
    listByCorrelationId,
  };
}
