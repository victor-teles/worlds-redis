/**
 * Durable streams: one Redis list of chunks per stream name, plus a meta
 * hash (`done`, `runId`).
 *
 * A chunk's index is its list position, assigned by the `RPUSH` in the one
 * script that appends it, so every reader (`get`, `getChunks`, `getInfo`)
 * sees one total order per stream, densely numbered from 0. Closing sets
 * `done`; a closed stream takes no more chunks, so `done` read together with
 * the list means the list is final.
 *
 * Streams are addressed by name on read; the run id only registers the name
 * for `list(runId)` (rule 24).
 *
 * Writes to one stream from this instance go through one queue: while an
 * append is in flight, later writes wait, and the next append carries all of
 * them at once (in call order), so a stream is not capped at one chunk per
 * round trip.
 *
 * Live readers are woken by a publish on the stream's own wake channel, read
 * every available chunk (up to a batch) per wake, and poll in case a wake is
 * missed: after 1 s, backing off to 8 s while the stream stays idle.
 */

import type {
  GetChunksOptions,
  StreamChunk,
  StreamChunksResponse,
  Streamer,
  StreamInfoResponse,
} from '@workflow/world';
import type { WorldContext } from './context.js';
import { STREAM_APPEND, STREAM_READ } from './lua/streams.js';
import { writeWithReceipt } from './operations.js';
import { evalScriptBuffer, unwrapReply } from './redis.js';

export type RedisStreamer = Streamer & { close(): Promise<void> };

/**
 * How long a caught-up reader waits for a wake before it reads again. Each
 * poll that finds nothing doubles the wait, up to the max. The max bounds
 * the delay after a missed wake (a subscriber reconnect), so it stays short.
 */
const POLL_INTERVAL_MS = 1_000;
const MAX_POLL_INTERVAL_MS = 2_000;

/**
 * Bounds on how many queued writes one append carries. A single write (or
 * `writeMulti` group) larger than this still goes whole, on its own.
 */
const MAX_APPEND_CHUNKS = 1_000;
const MAX_APPEND_BYTES = 1024 * 1024;

/**
 * How many chunks a live reader reads at once. It reads the next batch only
 * once the consumer has taken the last, so this bounds what it holds. Later
 * reads size the batch from the last one's mean chunk size to hold about
 * `READ_BATCH_BYTES` (growing at most twofold per read, within the min and
 * max): many small chunks (LLM tokens) per round trip, few large ones. The
 * script also stops a batch once it passes `READ_BATCH_BYTES`.
 */
const READ_BATCH_CHUNKS = 64;
const MIN_READ_BATCH_CHUNKS = 16;
const MAX_READ_BATCH_CHUNKS = 1_000;
const READ_BATCH_BYTES = 512 * 1024;

function nextReadBatch(chunks: Uint8Array[], current: number): number {
  if (chunks.length === 0) return current;
  let bytes = 0;
  for (const chunk of chunks) bytes += chunk.byteLength;
  const mean = Math.max(1, bytes / chunks.length);
  const target = Math.floor(READ_BATCH_BYTES / mean);
  return Math.min(
    MAX_READ_BATCH_CHUNKS,
    current * 2,
    Math.max(MIN_READ_BATCH_CHUNKS, target)
  );
}

/** Reads that fail in a row before a live reader errors. */
const MAX_CONSECUTIVE_READ_FAILURES = 5;

const DEFAULT_PAGE_LIMIT = 100;
const MAX_PAGE_LIMIT = 1_000;

/** The runtime may pass a run id it has not resolved yet. */
type RunIdArg = string | Promise<string>;

/** One accepted `write`, `writeMulti` or `close`, waiting to be appended. */
interface PendingWrite {
  runId: RunIdArg;
  /** The run id once known: set at once for a string, on resolve otherwise. */
  knownRunId: string | undefined;
  chunks: Uint8Array[];
  bytes: number;
  close: boolean;
  resolve(): void;
  reject(error: unknown): void;
}

/** The write queue of one stream; it exists while writes are pending. */
interface WriteLane {
  queue: PendingWrite[];
  /** Settles once the queue is empty; never rejects. */
  drained: Promise<void>;
}

interface StreamState {
  done: boolean;
  /** Chunks stored so far. */
  length: number;
  /** The chunks read, from the requested start. */
  chunks: Uint8Array[];
}

function toBytes(chunk: string | Uint8Array): Uint8Array {
  // A queued batch must keep identical bytes across reconnects.
  return typeof chunk === 'string'
    ? new TextEncoder().encode(chunk)
    : new Uint8Array(chunk);
}

/** A plain `Uint8Array` copy: the runtime must never see a `Buffer`. */
function toPlainBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return new Uint8Array(value);
  return new TextEncoder().encode(String(value));
}

function pageLimit(limit: number | undefined): number {
  if (limit === undefined || !Number.isFinite(limit)) return DEFAULT_PAGE_LIMIT;
  return Math.min(MAX_PAGE_LIMIT, Math.max(1, Math.trunc(limit)));
}

function encodeCursor(index: number): string {
  return Buffer.from(JSON.stringify({ i: index })).toString('base64');
}

/** The cursor's start index; an unreadable cursor restarts from 0. */
function decodeCursor(cursor: string | undefined): number {
  if (!cursor) return 0;
  try {
    const decoded = JSON.parse(Buffer.from(cursor, 'base64').toString('utf8'));
    const index = decoded?.i;
    return Number.isSafeInteger(index) && index >= 0 ? index : 0;
  } catch {
    return 0;
  }
}

function streamerClosedError(): Error {
  return new Error('Cannot read stream: the Redis streamer has been closed');
}

export function createStreamer(ctx: WorldContext): RedisStreamer {
  const { redis, keys, signals } = ctx;
  const prefix = keys.prefix;

  let closed = false;
  /** Aborts every open reader; filled by `get`, drained by `close`. */
  const readers = new Set<() => void>();
  // Writes to one stream from this instance land in call order, even when
  // their run id is a promise that later writes do not wait on.
  const lanes = new Map<string, WriteLane>();

  function enqueue(
    runId: RunIdArg,
    name: string,
    chunks: Uint8Array[],
    close: boolean
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let bytes = 0;
      for (const chunk of chunks) bytes += chunk.byteLength;
      const entry: PendingWrite = {
        runId,
        knownRunId: typeof runId === 'string' ? runId : undefined,
        chunks,
        bytes,
        close,
        resolve,
        reject,
      };
      if (typeof runId !== 'string') {
        // Lets a later append take this write along once its id is known.
        Promise.resolve(runId).then(
          (id) => {
            entry.knownRunId = id;
          },
          () => {}
        );
      }
      const lane = lanes.get(name);
      if (lane) {
        lane.queue.push(entry);
        return;
      }
      const created: WriteLane = { queue: [entry], drained: Promise.resolve() };
      lanes.set(name, created);
      created.drained = drain(name, created);
    });
  }

  /**
   * Appends the lane's writes in call order. Each append carries the head
   * write plus every queued write after it with the same known run id, up to
   * the batch bounds and the first close; each write settles with its append.
   */
  async function drain(name: string, lane: WriteLane): Promise<void> {
    while (lane.queue.length > 0) {
      const head = lane.queue[0]!;
      let runId: string;
      try {
        runId = await head.runId;
      } catch (error) {
        lane.queue.shift();
        head.reject(error);
        continue;
      }
      const batch = [lane.queue.shift()!];
      let count = head.chunks.length;
      let bytes = head.bytes;
      let close = head.close;
      while (!close && lane.queue.length > 0) {
        const next = lane.queue[0]!;
        if (next.knownRunId !== runId) break;
        if (
          count + next.chunks.length > MAX_APPEND_CHUNKS ||
          bytes + next.bytes > MAX_APPEND_BYTES
        ) {
          break;
        }
        lane.queue.shift();
        batch.push(next);
        count += next.chunks.length;
        bytes += next.bytes;
        close = next.close;
      }
      const chunks =
        batch.length === 1 ? head.chunks : batch.flatMap((w) => w.chunks);
      try {
        await append(runId, name, chunks, close);
        for (const write of batch) write.resolve();
      } catch (error) {
        // A failed append rejects the writes it carried, and only those.
        for (const write of batch) write.reject(error);
      }
    }
    lanes.delete(name);
  }

  async function append(
    runId: string,
    name: string,
    chunks: Uint8Array[],
    close: boolean
  ): Promise<void> {
    await writeWithReceipt(redis, STREAM_APPEND, [
      prefix,
      name,
      runId,
      close ? '1' : '0',
      ...chunks,
    ]);
  }

  async function read(
    name: string,
    start: number,
    count: number,
    maxBytes = 0
  ): Promise<StreamState> {
    const reply = await evalScriptBuffer(
      redis,
      STREAM_READ,
      [],
      [prefix, name, start, count, maxBytes]
    );
    const [done, length, ...chunks] = unwrapReply(STREAM_READ, reply);
    return {
      done: Number(done) === 1,
      length: Number(length),
      chunks: chunks.map(toPlainBytes),
    };
  }

  /**
   * A pull-based reader from `startIndex`. Resolves once it listens for
   * wakes, so a write made after `get` resolves is never waited on for a poll.
   */
  async function openReader(
    name: string,
    startIndex: number
  ): Promise<ReadableStream<Uint8Array>> {
    let index = startIndex;
    let finished = false;
    let failures = 0;
    /** Counts wakes, so a wake that lands during a read is not lost. */
    let wakes = 0;
    /**
     * The wake count of the last read that reached the end of the stream:
     * while no wake has come since, there is nothing new to read.
     */
    let caughtUpAt: number | undefined;
    let pollInterval = POLL_INTERVAL_MS;
    let batchSize = READ_BATCH_CHUNKS;
    let waiter: (() => void) | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let unsubscribe: (() => void) | undefined;
    let controller: ReadableStreamDefaultController<Uint8Array> | undefined;

    const wake = () => {
      wakes++;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      const resolve = waiter;
      waiter = undefined;
      resolve?.();
    };
    const poll = () => {
      timer = undefined;
      pollInterval = Math.min(pollInterval * 2, MAX_POLL_INTERVAL_MS);
      wake();
    };
    const waitForWake = () =>
      new Promise<void>((resolve) => {
        waiter = resolve;
        timer = setTimeout(poll, pollInterval);
      });
    /** Stops listening and waiting; true the first time only. */
    const detach = (): boolean => {
      if (finished) return false;
      finished = true;
      readers.delete(abort);
      unsubscribe?.();
      unsubscribe = undefined;
      wake();
      return true;
    };
    const abort = () => {
      if (!detach()) return;
      try {
        controller?.error(streamerClosedError());
      } catch {
        // Already closed or cancelled.
      }
    };

    readers.add(abort);
    try {
      const stop = await signals.subscribe(keys.wakeStreamChannel(name), wake);
      if (finished) stop();
      else unsubscribe = stop;
    } catch (error) {
      detach();
      throw error;
    }
    if (finished) throw streamerClosedError();

    return new ReadableStream<Uint8Array>({
      start(c) {
        controller = c;
      },
      async pull(c) {
        while (!finished) {
          // Caught up and no wake since: skip the read that would find nothing.
          if (caughtUpAt === wakes) {
            await waitForWake();
            if (finished) return;
          }
          caughtUpAt = undefined;
          const seen = wakes;
          let state: StreamState;
          try {
            state = await read(name, index, batchSize, READ_BATCH_BYTES);
            failures = 0;
          } catch (error) {
            if (finished) return;
            failures++;
            if (failures >= MAX_CONSECUTIVE_READ_FAILURES) {
              detach();
              c.error(error);
              return;
            }
            await waitForWake();
            continue;
          }
          if (finished) return;
          let delivered = false;
          for (const chunk of state.chunks) {
            index++;
            // An empty chunk keeps its index but carries nothing to deliver.
            if (chunk.byteLength === 0) continue;
            c.enqueue(chunk);
            delivered = true;
          }
          if (state.chunks.length > 0) {
            pollInterval = POLL_INTERVAL_MS;
            batchSize = nextReadBatch(state.chunks, batchSize);
          }
          const atEnd = index >= state.length;
          // `done` was read with the list, so nothing follows the end.
          if (atEnd && state.done) {
            detach();
            c.close();
            return;
          }
          if (atEnd) caughtUpAt = seen;
          if (delivered) return;
        }
      },
      cancel() {
        detach();
      },
    });
  }

  return {
    streams: {
      async write(runId: RunIdArg, name: string, chunk: string | Uint8Array) {
        await enqueue(runId, name, [toBytes(chunk)], false);
      },

      async writeMulti(
        runId: RunIdArg,
        name: string,
        chunks: (string | Uint8Array)[]
      ) {
        if (chunks.length === 0) return;
        await enqueue(runId, name, chunks.map(toBytes), false);
      },

      async close(runId: RunIdArg, name: string) {
        await enqueue(runId, name, [], true);
      },

      async get(_runId: string, name: string, startIndex = 0) {
        if (closed) throw streamerClosedError();
        let start = Number.isFinite(startIndex) ? Math.trunc(startIndex) : 0;
        if (start < 0) {
          const { length } = await read(name, 0, 0);
          start = Math.max(0, length + start);
        }
        return openReader(name, start);
      },

      async list(runId: string) {
        const names = await redis.smembers(keys.runStreams(runId));
        return names.sort();
      },

      async getChunks(
        _runId: string,
        name: string,
        options?: GetChunksOptions
      ): Promise<StreamChunksResponse> {
        const limit = pageLimit(options?.limit);
        const start = decodeCursor(options?.cursor);
        const state = await read(name, start, limit + 1);
        const hasMore = state.chunks.length > limit;
        const data: StreamChunk[] = state.chunks
          .slice(0, limit)
          .map((bytes, i) => ({ index: start + i, data: bytes }));
        return {
          data,
          cursor: hasMore ? encodeCursor(start + data.length) : null,
          hasMore,
          done: state.done,
        };
      },

      async getInfo(_runId: string, name: string): Promise<StreamInfoResponse> {
        const { length, done } = await read(name, 0, 0);
        return { tailIndex: length - 1, done };
      },
    },

    async close() {
      if (closed) return;
      closed = true;
      for (const abort of [...readers]) abort();
      // Let accepted writes land before the World closes the connection.
      await Promise.all([...lanes.values()].map((lane) => lane.drained));
    },
  };
}
