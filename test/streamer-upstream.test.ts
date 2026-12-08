/**
 * Cases ported from the Postgres World's stream tests (pinned upstream):
 * `packages/world-postgres/test/stream-concurrent-writers.test.ts`,
 * `stream-post-eof-duplicates.test.ts` and `stream-offset.test.ts`.
 *
 * Not ported: "a write lands after a chunk from a writer whose clock runs
 * ahead". It forges a chunk id from a future ULID; here a chunk's index is
 * its list position, so no clock takes part in the order.
 */
import { afterAll, describe, expect, inject, test } from 'vitest';
import { resolveConfig } from '../src/config.js';
import { createKeys } from '../src/keys.js';
import { createConnections } from '../src/redis.js';
import { createStreamer, type RedisStreamer } from '../src/streamer.js';
import { createTestRedis, newRunId, uniquePrefix } from './helpers.js';

const decode = (chunk: Uint8Array) => new TextDecoder().decode(chunk);

async function readAll(stream: ReadableStream<Uint8Array>): Promise<string[]> {
  const out: string[] = [];
  for await (const chunk of stream) out.push(decode(chunk));
  return out;
}

describe('ported upstream stream cases', () => {
  const prefix = uniquePrefix('streamer-upstream');
  const closers: (() => Promise<void>)[] = [];
  const keys = createKeys(prefix);
  const redis = createTestRedis();

  /** One streamer per simulated process, each on its own connections. */
  const newStreamer = (): RedisStreamer => {
    const config = resolveConfig({
      url: inject('redisUrl'),
      keyPrefix: prefix,
    });
    const connections = createConnections(config);
    const streamer = createStreamer({
      config,
      redis: connections.redis,
      keys,
      signals: connections.signals,
      now: () => Date.now(),
    });
    closers.push(async () => {
      await streamer.close();
      await connections.close();
    });
    return streamer;
  };

  const reader = newStreamer();
  const writerA = newStreamer();
  const writerB = newStreamer();
  let counter = 0;
  const newName = () => `strm_up_${++counter}`;

  afterAll(async () => {
    for (const close of closers) await close();
    await redis.quit();
  });

  async function storedChunks(runId: string, name: string) {
    const stored: string[] = [];
    let cursor: string | undefined;
    for (;;) {
      const page = await reader.streams.getChunks(runId, name, {
        cursor,
        limit: 100,
      });
      stored.push(...page.data.map((c) => decode(c.data)));
      if (!page.hasMore) return stored;
      cursor = page.cursor ?? undefined;
    }
  }

  describe('concurrent writers', () => {
    test('a live reader sees every chunk of two writers in stored order', async () => {
      const runId = newRunId();
      const name = newName();
      const perWriter = 150;

      // `get` resolves once the reader listens for wakes.
      const live = readAll(await reader.streams.get(runId, name));
      const write = async (streamer: RedisStreamer, tag: string) => {
        for (let i = 0; i < perWriter; i++) {
          await streamer.streams.write(runId, name, `${tag}${i}`);
        }
      };
      await Promise.all([write(writerA, 'a'), write(writerB, 'b')]);
      await writerA.streams.close(runId, name);

      const delivered = await live;
      const stored = await storedChunks(runId, name);
      expect(stored).toHaveLength(2 * perWriter);
      expect(new Set(delivered).size).toBe(delivered.length);
      expect(delivered).toEqual(stored);
      for (const tag of ['a', 'b']) {
        expect(delivered.filter((c) => c.startsWith(tag))).toEqual(
          Array.from({ length: perWriter }, (_, i) => `${tag}${i}`)
        );
      }
    });

    test('a write whose runId resolves late does not hide later writes from a live reader', async () => {
      const runId = newRunId();
      const name = newName();
      const live = readAll(await reader.streams.get(runId, name));

      let resolveRunId!: (id: string) => void;
      const lateRunId = new Promise<string>((r) => {
        resolveRunId = r;
      });
      const writeMulti = writerA.streams.writeMulti! as (
        runId: string | Promise<string>,
        name: string,
        chunks: string[]
      ) => Promise<void>;
      const slow = writeMulti(lateRunId, name, ['s0', 's1']);
      await writerB.streams.write(runId, name, 'fast');
      resolveRunId(runId);
      await slow;
      await writerB.streams.close(runId, name);

      const delivered = await live;
      const stored = await storedChunks(runId, name);
      expect([...delivered].sort()).toEqual(['fast', 's0', 's1']);
      expect(delivered).toEqual(stored);
    });

    test('a reader that resumes by index after a live read sees no gaps or repeats', async () => {
      const runId = newRunId();
      const name = newName();
      const perWriter = 100;
      const reader1 = (await reader.streams.get(runId, name)).getReader();

      const write = async (streamer: RedisStreamer, tag: string) => {
        for (let i = 0; i < perWriter; i++) {
          await streamer.streams.write(runId, name, `${tag}${i}`);
        }
      };
      const writes = Promise.all([write(writerA, 'a'), write(writerB, 'b')]);

      const firstPart: string[] = [];
      while (firstPart.length < perWriter) {
        const { value, done } = await reader1.read();
        if (done) break;
        firstPart.push(decode(value));
      }
      await reader1.cancel();
      await writes;
      await writerA.streams.close(runId, name);

      const rest = await readAll(
        await reader.streams.get(runId, name, firstPart.length)
      );
      const all = [...firstPart, ...rest];
      expect(all).toHaveLength(2 * perWriter);
      expect(new Set(all).size).toBe(all.length);
    });
  });

  describe('reads after a retried terminal write', () => {
    async function writeStreamWithRetriedClose(runId: string, name: string) {
      for (const text of ['a', 'b', 'c', 'd', 'e']) {
        await reader.streams.write(runId, name, text);
      }
      await reader.streams.close(runId, name);
      await reader.streams.write(runId, name, 'e');
      await reader.streams.close(runId, name);
    }

    test('getChunks() excludes rows written after the first EOF', async () => {
      const runId = newRunId();
      const name = newName();
      await writeStreamWithRetriedClose(runId, name);
      const result = await reader.streams.getChunks(runId, name);
      expect(result.data.map((c) => decode(c.data))).toEqual([
        'a',
        'b',
        'c',
        'd',
        'e',
      ]);
      expect(result.hasMore).toBe(false);
      expect(result.done).toBe(true);
    });

    test('getChunks() paginates only up to the first EOF, not past it', async () => {
      const runId = newRunId();
      const name = newName();
      await writeStreamWithRetriedClose(runId, name);

      const page = await reader.streams.getChunks(runId, name, { limit: 3 });
      expect(page.data.map((c) => decode(c.data))).toEqual(['a', 'b', 'c']);
      expect(page.hasMore).toBe(true);
      expect(page.cursor).not.toBeNull();

      const rest = await reader.streams.getChunks(runId, name, {
        cursor: page.cursor ?? undefined,
      });
      expect(rest.data.map((c) => decode(c.data))).toEqual(['d', 'e']);
      expect(rest.hasMore).toBe(false);
    });

    test('getInfo() does not count rows written after the first EOF', async () => {
      const runId = newRunId();
      const name = newName();
      await writeStreamWithRetriedClose(runId, name);
      expect(await reader.streams.getInfo(runId, name)).toEqual({
        tailIndex: 4,
        done: true,
      });
    });
  });

  describe('offsets', () => {
    test('a repeated notification for a skipped chunk does not consume the offset twice', async () => {
      const runId = newRunId();
      const name = newName();
      const stream = await reader.streams.get(runId, name, 2);
      const r = stream.getReader();
      try {
        await reader.streams.write(runId, name, 'first');
        // Replay the wake the write already published.
        await redis.publish(keys.wakeStreamChannel(name), name);
        await reader.streams.write(runId, name, 'second');
        await reader.streams.write(runId, name, 'third');
        const result = await r.read();
        expect(result.done).toBe(false);
        expect(decode(result.value as Uint8Array)).toBe('third');
      } finally {
        await r.cancel();
      }
    });
  });
});
