import { afterAll, describe, expect, inject, it } from 'vitest';
import { resolveConfig } from '../src/config.js';
import { createKeys } from '../src/keys.js';
import { createConnections } from '../src/redis.js';
import { createStreamer, type RedisStreamer } from '../src/streamer.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';

/** One streamer on its own connections: a simulated process. */
function openStreamer(prefix: string) {
  const config = resolveConfig({ url: inject('redisUrl'), keyPrefix: prefix });
  const connections = createConnections(config);
  const keys = createKeys(prefix);
  const streamer = createStreamer({
    config,
    redis: connections.redis,
    keys,
    signals: connections.signals,
    now: () => Date.now(),
  });
  return {
    streamer,
    keys,
    async close() {
      await streamer.close();
      await connections.close();
    },
  };
}

const text = (chunk: Uint8Array) => new TextDecoder().decode(chunk);

async function readAll(stream: ReadableStream<Uint8Array>): Promise<string[]> {
  const out: string[] = [];
  for await (const chunk of stream) out.push(text(chunk));
  return out;
}

/** Every stored chunk, read page by page. */
async function storedChunks(
  streamer: RedisStreamer,
  runId: string,
  name: string,
  limit = 100
): Promise<string[]> {
  const stored: string[] = [];
  let cursor: string | undefined;
  for (;;) {
    const page = await streamer.streams.getChunks(runId, name, {
      cursor,
      limit,
    });
    stored.push(...page.data.map((c) => text(c.data)));
    if (!page.hasMore) return stored;
    cursor = page.cursor ?? undefined;
  }
}

/** A promise every writer awaits, so they start together. */
function startSignal() {
  let release!: () => void;
  const started = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { started, release };
}

describe('streamer', () => {
  const prefix = uniquePrefix('streamer');
  const opened: ReturnType<typeof openStreamer>[] = [];
  const open = () => {
    const instance = openStreamer(prefix);
    opened.push(instance);
    return instance;
  };
  const main = open();
  const { streamer } = main;
  const redis = createTestRedis();
  let counter = 0;
  const newName = (label = 'stream') => `strm_${label}_${++counter}`;

  afterAll(async () => {
    for (const instance of opened) await instance.close();
    await redis.quit();
  });

  async function writeText(runId: string, name: string, chunks: string[]) {
    for (const chunk of chunks)
      await streamer.streams.write(runId, name, chunk);
  }

  describe('order', () => {
    it('gives a live reader the order getChunks pages return, under 8 concurrent writers', async () => {
      const runId = newRunId();
      const name = newName('concurrent');
      const writers = Array.from({ length: 8 }, () => open().streamer);
      const perWriter = 40;

      const live = readAll(await streamer.streams.get(runId, name));
      const { started, release } = startSignal();
      const writes = writers.map(async (writer, w) => {
        await started;
        for (let i = 0; i < perWriter; i += 4) {
          // Mix single writes and groups: a group lands whole.
          if (i % 8 === 0) {
            await writer.streams.writeMulti!(runId, name, [
              `w${w}:${i}`,
              `w${w}:${i + 1}`,
            ]);
            await writer.streams.write(runId, name, `w${w}:${i + 2}`);
            await writer.streams.write(runId, name, `w${w}:${i + 3}`);
          } else {
            for (let j = i; j < i + 4; j++) {
              await writer.streams.write(runId, name, `w${w}:${j}`);
            }
          }
        }
      });
      release();
      await Promise.all(writes);
      await writers[0].streams.close(runId, name);

      const delivered = await live;
      const stored = await storedChunks(streamer, runId, name, 7);
      expect(stored).toHaveLength(8 * perWriter);
      expect(new Set(delivered).size).toBe(delivered.length);
      expect(delivered).toEqual(stored);
      for (let w = 0; w < 8; w++) {
        expect(delivered.filter((c) => c.startsWith(`w${w}:`))).toEqual(
          Array.from({ length: perWriter }, (_, i) => `w${w}:${i}`)
        );
      }
      // `get` from an index agrees with the page order too.
      expect(
        await readAll(await streamer.streams.get(runId, name, 100))
      ).toEqual(stored.slice(100));
    });

    it('lands writes in call order when an earlier run id resolves late', async () => {
      const runId = newRunId();
      const name = newName('late-run-id');
      let resolveRunId!: (id: string) => void;
      const lateRunId = new Promise<string>((resolve) => {
        resolveRunId = resolve;
      });
      const write = streamer.streams.write as (
        runId: string | Promise<string>,
        name: string,
        chunk: string
      ) => Promise<void>;
      const first = write(lateRunId, name, 'first');
      const second = write(runId, name, 'second');
      resolveRunId(runId);
      await Promise.all([first, second]);
      await streamer.streams.close(runId, name);
      expect(await storedChunks(streamer, runId, name)).toEqual([
        'first',
        'second',
      ]);
    });
  });

  describe('get', () => {
    it('waits on a stream with no chunks and no run, then receives the first write', async () => {
      const runId = newRunId();
      const name = newName('before-first-write');
      const reader = (await streamer.streams.get(runId, name)).getReader();
      let settled = false;
      const firstRead = reader.read().then((result) => {
        settled = true;
        return result;
      });
      // A full round trip to Redis: the reader is still waiting, not failed.
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: -1,
        done: false,
      });
      expect(settled).toBe(false);

      await streamer.streams.write(runId, name, 'hello');
      const result = await firstRead;
      expect(result.done).toBe(false);
      expect(text(result.value!)).toBe('hello');

      await streamer.streams.close(runId, name);
      expect((await reader.read()).done).toBe(true);
    });

    it('starts a negative startIndex that many chunks before the end', async () => {
      const runId = newRunId();
      const name = newName('negative');
      await writeText(runId, name, ['c0', 'c1', 'c2', 'c3']);
      await streamer.streams.close(runId, name);
      expect(
        await readAll(await streamer.streams.get(runId, name, -2))
      ).toEqual(['c2', 'c3']);
      expect(
        await readAll(await streamer.streams.get(runId, name, -100))
      ).toEqual(['c0', 'c1', 'c2', 'c3']);
    });

    it('resolves a negative startIndex on an open stream, then reads live', async () => {
      const runId = newRunId();
      const name = newName('negative-open');
      await writeText(runId, name, ['c0', 'c1', 'c2']);
      const stream = await streamer.streams.get(runId, name, -1);
      await streamer.streams.write(runId, name, 'c3');
      await streamer.streams.close(runId, name);
      expect(await readAll(stream)).toEqual(['c2', 'c3']);
    });

    it('waits past the end of an open stream until its index is written', async () => {
      const runId = newRunId();
      const name = newName('past-end-open');
      await writeText(runId, name, ['c0', 'c1']);
      const stream = await streamer.streams.get(runId, name, 4);
      await writeText(runId, name, ['c2', 'c3', 'c4', 'c5']);
      await streamer.streams.close(runId, name);
      expect(await readAll(stream)).toEqual(['c4', 'c5']);
    });

    it('ends at once past the end of a closed stream', async () => {
      const runId = newRunId();
      const name = newName('past-end-closed');
      await writeText(runId, name, ['c0', 'c1']);
      await streamer.streams.close(runId, name);
      expect(await readAll(await streamer.streams.get(runId, name, 5))).toEqual(
        []
      );
      expect(await readAll(await streamer.streams.get(runId, name, 2))).toEqual(
        []
      );
    });

    it('never delivers a chunk before startIndex, even one written live', async () => {
      const runId = newRunId();
      const name = newName('start-live');
      const stream = await streamer.streams.get(runId, name, 1);
      await writeText(runId, name, ['c0', 'c1']);
      await streamer.streams.close(runId, name);
      expect(await readAll(stream)).toEqual(['c1']);
    });

    it('resumes by index after a cancelled live read with no gap or repeat', async () => {
      const runId = newRunId();
      const name = newName('resume');
      const writerA = open().streamer;
      const writerB = open().streamer;
      const perWriter = 60;

      const reader1 = (await streamer.streams.get(runId, name)).getReader();
      const { started, release } = startSignal();
      const writes = [writerA, writerB].map(async (writer, w) => {
        await started;
        for (let i = 0; i < perWriter; i++) {
          await writer.streams.write(runId, name, `${w}:${i}`);
        }
      });
      release();

      const firstPart: string[] = [];
      while (firstPart.length < perWriter) {
        const { value, done } = await reader1.read();
        if (done) break;
        firstPart.push(text(value));
      }
      await reader1.cancel();
      await Promise.all(writes);
      await writerA.streams.close(runId, name);

      const rest = await readAll(
        await streamer.streams.get(runId, name, firstPart.length)
      );
      const all = [...firstPart, ...rest];
      expect(all).toHaveLength(2 * perWriter);
      expect(new Set(all).size).toBe(all.length);
      expect(all).toEqual(await storedChunks(streamer, runId, name));
    });

    it('detaches on cancel: no subscription is left behind', async () => {
      const isolated = openStreamer(uniquePrefix('streamer-cancel'));
      try {
        const channel = isolated.keys.wakeStreamChannel('idle');
        const subscribers = async () => {
          const reply = (await redis.pubsub('NUMSUB', channel)) as [
            string,
            number,
          ];
          return Number(reply[1]);
        };
        const runId = newRunId();
        const reader = (
          await isolated.streamer.streams.get(runId, 'idle')
        ).getReader();
        const pending = reader.read();
        expect(await subscribers()).toBe(1);
        await reader.cancel();
        expect((await pending).done).toBe(true);
        await expect.poll(subscribers).toBe(0);
      } finally {
        await isolated.close();
      }
    });

    it('errors open readers and refuses new ones once the streamer closes', async () => {
      const isolated = openStreamer(prefix);
      const runId = newRunId();
      const name = newName('streamer-close');
      const reader = (
        await isolated.streamer.streams.get(runId, name)
      ).getReader();
      const ended = expect(reader.read()).rejects.toThrow(/closed/);
      await isolated.close();
      await ended;
      await expect(isolated.streamer.streams.get(runId, name)).rejects.toThrow(
        /closed/
      );
      // A second close is harmless.
      await isolated.streamer.close();
    });
  });

  describe('close', () => {
    it('reads back a..e after a, b, c, d, e, close, e, close', async () => {
      const runId = newRunId();
      const name = newName('post-eof');
      await writeText(runId, name, ['a', 'b', 'c', 'd', 'e']);
      await streamer.streams.close(runId, name);
      await streamer.streams.write(runId, name, 'e');
      await streamer.streams.writeMulti!(runId, name, ['f', 'g']);
      await streamer.streams.close(runId, name);

      const expected = ['a', 'b', 'c', 'd', 'e'];
      expect(await readAll(await streamer.streams.get(runId, name))).toEqual(
        expected
      );
      expect(await storedChunks(streamer, runId, name)).toEqual(expected);
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: 4,
        done: true,
      });
    });

    it('closes a stream with no chunks', async () => {
      const runId = newRunId();
      const name = newName('empty-closed');
      await streamer.streams.close(runId, name);
      expect(await readAll(await streamer.streams.get(runId, name))).toEqual(
        []
      );
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: -1,
        done: true,
      });
    });

    it('ends a live reader when the stream closes', async () => {
      const runId = newRunId();
      const name = newName('live-close');
      const stream = await streamer.streams.get(runId, name);
      await streamer.streams.write(runId, name, 'only');
      await streamer.streams.close(runId, name);
      expect(await readAll(stream)).toEqual(['only']);
    });
  });

  describe('coalescing', () => {
    it('lands writes issued without waiting in call order, in fewer appends', async () => {
      const config = resolveConfig({
        url: inject('redisUrl'),
        keyPrefix: prefix,
      });
      const connections = createConnections(config);
      const counted = createStreamer({
        config,
        redis: connections.redis,
        keys: createKeys(prefix),
        signals: connections.signals,
        now: () => Date.now(),
      });
      const evalsha = connections.redis.evalsha.bind(connections.redis);
      let appends = 0;
      connections.redis.evalsha = ((...args: Parameters<typeof evalsha>) => {
        appends++;
        return evalsha(...args);
      }) as typeof evalsha;
      try {
        const runId = newRunId();
        const name = newName('coalesce');
        const live = readAll(await streamer.streams.get(runId, name));
        const expected = Array.from({ length: 300 }, (_, i) => `c${i}`);
        const writes: Promise<void>[] = [];
        for (let i = 0; i < expected.length; i += 3) {
          writes.push(counted.streams.write(runId, name, expected[i]!));
          writes.push(
            counted.streams.writeMulti!(runId, name, [
              expected[i + 1]!,
              expected[i + 2]!,
            ])
          );
        }
        writes.push(counted.streams.close(runId, name));
        // Refused: the stream is closed by the time it is appended.
        writes.push(counted.streams.write(runId, name, 'after-close'));
        await Promise.all(writes);

        expect(appends).toBeGreaterThan(0);
        expect(appends).toBeLessThan(writes.length / 4);
        expect(await storedChunks(streamer, runId, name)).toEqual(expected);
        expect(await live).toEqual(expected);
        expect(await streamer.streams.list(runId)).toEqual([name]);
      } finally {
        await counted.close();
        await connections.close();
      }
    });

    it('never carries writes past a close in the same append', async () => {
      const runId = newRunId();
      const name = newName('close-in-batch');
      const writes = [
        streamer.streams.write(runId, name, 'a'),
        streamer.streams.write(runId, name, 'b'),
        streamer.streams.close(runId, name),
        streamer.streams.write(runId, name, 'c'),
        streamer.streams.writeMulti!(runId, name, ['d', 'e']),
      ];
      await Promise.all(writes);
      expect(await storedChunks(streamer, runId, name)).toEqual(['a', 'b']);
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: 1,
        done: true,
      });
    });

    it('registers the stream under every run id that writes to it', async () => {
      const runA = newRunId();
      const runB = newRunId();
      const name = newName('two-runs');
      await streamer.streams.write(runA, name, 'a1');
      await streamer.streams.write(runA, name, 'a2');
      await streamer.streams.write(runB, name, 'b1');
      await streamer.streams.write(runA, name, 'a3');
      expect(await streamer.streams.list(runA)).toEqual([name]);
      expect(await streamer.streams.list(runB)).toEqual([name]);
      expect(await storedChunks(streamer, runA, name)).toEqual([
        'a1',
        'a2',
        'b1',
        'a3',
      ]);
      // The global name stays writable by both runs, and is marked shared
      // for good: no checked reader treats it as either run's own.
      expect(await streamer.streamOwnership(name)).toEqual({
        state: 'shared',
        owner: runA,
        pinned: false,
      });
    });
  });

  describe('writeMulti', () => {
    it('keeps chunk order and writes nothing for an empty array', async () => {
      const runId = newRunId();
      const name = newName('multi');
      await streamer.streams.writeMulti!(runId, name, []);
      expect(await streamer.streams.list(runId)).toEqual([]);
      await streamer.streams.writeMulti!(runId, name, [
        'a',
        new TextEncoder().encode('b'),
        'c',
      ]);
      await streamer.streams.write(runId, name, 'd');
      expect(await storedChunks(streamer, runId, name)).toEqual([
        'a',
        'b',
        'c',
        'd',
      ]);
    });
  });

  describe('getChunks', () => {
    it('paginates with an opaque cursor', async () => {
      const runId = newRunId();
      const name = newName('pages');
      await writeText(runId, name, ['a', 'b', 'c']);
      await streamer.streams.close(runId, name);

      const page1 = await streamer.streams.getChunks(runId, name, {
        limit: 2,
      });
      expect(page1.data.map((c) => c.index)).toEqual([0, 1]);
      expect(page1.data.map((c) => text(c.data))).toEqual(['a', 'b']);
      expect(page1.hasMore).toBe(true);
      expect(page1.done).toBe(true);
      expect(typeof page1.cursor).toBe('string');

      const page2 = await streamer.streams.getChunks(runId, name, {
        limit: 2,
        cursor: page1.cursor!,
      });
      expect(page2).toEqual({
        data: [{ index: 2, data: new TextEncoder().encode('c') }],
        cursor: null,
        hasMore: false,
        done: true,
      });
    });

    it('reports no more pages on a page that ends exactly at the end', async () => {
      const runId = newRunId();
      const name = newName('exact');
      await streamer.streams.writeMulti!(runId, name, ['a', 'b']);
      await streamer.streams.close(runId, name);
      const page = await streamer.streams.getChunks(runId, name, { limit: 2 });
      expect(page.data).toHaveLength(2);
      expect(page.hasMore).toBe(false);
      expect(page.cursor).toBeNull();
      expect(page.done).toBe(true);
    });

    it('continues from a cursor as an open stream grows', async () => {
      const runId = newRunId();
      const name = newName('growing');
      await streamer.streams.writeMulti!(runId, name, ['a', 'b']);
      const page1 = await streamer.streams.getChunks(runId, name, {
        limit: 1,
      });
      expect(page1.hasMore).toBe(true);
      expect(page1.done).toBe(false);

      await streamer.streams.write(runId, name, 'c');
      const page2 = await streamer.streams.getChunks(runId, name, {
        cursor: page1.cursor!,
      });
      expect(page2.data.map((c) => c.index)).toEqual([1, 2]);
      expect(page2.data.map((c) => text(c.data))).toEqual(['b', 'c']);
      expect(page2.done).toBe(false);
      expect(page2.hasMore).toBe(false);
    });

    it('returns an empty page for a stream that does not exist', async () => {
      expect(
        await streamer.streams.getChunks(newRunId(), newName('missing'))
      ).toEqual({ data: [], cursor: null, hasMore: false, done: false });
    });

    it('restarts from the beginning on an invalid cursor', async () => {
      const runId = newRunId();
      const name = newName('bad-cursor');
      await writeText(runId, name, ['data']);
      for (const cursor of ['not-valid-base64-json', 'e30=', 'eyJpIjotM30=']) {
        const page = await streamer.streams.getChunks(runId, name, { cursor });
        expect(page.data.map((c) => c.index)).toEqual([0]);
      }
    });

    it('defaults the page to 100 chunks and caps it at 1000', async () => {
      const runId = newRunId();
      const name = newName('limits');
      const chunks = Array.from({ length: 1005 }, (_, i) => `c${i}`);
      await streamer.streams.writeMulti!(runId, name, chunks);

      const byDefault = await streamer.streams.getChunks(runId, name);
      expect(byDefault.data).toHaveLength(100);
      expect(byDefault.hasMore).toBe(true);

      const capped = await streamer.streams.getChunks(runId, name, {
        limit: 5000,
      });
      expect(capped.data).toHaveLength(1000);
      expect(capped.hasMore).toBe(true);
      const last = await streamer.streams.getChunks(runId, name, {
        limit: 5000,
        cursor: capped.cursor!,
      });
      expect(last.data.map((c) => c.index)).toEqual([
        1000, 1001, 1002, 1003, 1004,
      ]);
      expect(last.hasMore).toBe(false);

      // A zero limit still makes progress.
      const one = await streamer.streams.getChunks(runId, name, { limit: 0 });
      expect(one.data).toHaveLength(1);
    });
  });

  describe('getInfo', () => {
    it('reports tailIndex and done', async () => {
      const runId = newRunId();
      const name = newName('info');
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: -1,
        done: false,
      });
      await streamer.streams.write(runId, name, 'a');
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: 0,
        done: false,
      });
      await writeText(runId, name, ['b', 'c']);
      await streamer.streams.close(runId, name);
      expect(await streamer.streams.getInfo(runId, name)).toEqual({
        tailIndex: 2,
        done: true,
      });
    });
  });

  describe('list', () => {
    it('lists the names written under a run, once each, and no others', async () => {
      const runId = newRunId();
      const otherRunId = newRunId();
      expect(await streamer.streams.list(runId)).toEqual([]);

      await writeText(runId, 'strm-b', ['1', '2', '3']);
      await streamer.streams.writeMulti!(runId, 'strm-a', ['x']);
      await streamer.streams.close(runId, 'strm-c-only-closed');
      await streamer.streams.write(otherRunId, 'strm-other', 'y');

      expect(await streamer.streams.list(runId)).toEqual([
        'strm-a',
        'strm-b',
        'strm-c-only-closed',
      ]);
      expect(await streamer.streams.list(otherRunId)).toEqual(['strm-other']);
    });
  });

  describe('bytes', () => {
    it('stores bytes verbatim and returns plain Uint8Array', async () => {
      const runId = newRunId();
      const name = newName('bytes');
      const binary = new Uint8Array(256).map((_, i) => i);
      await streamer.streams.write(runId, name, binary);
      await streamer.streams.write(runId, name, Buffer.from('from a buffer'));
      await streamer.streams.write(runId, name, 'héllo wörld 🌍');
      await streamer.streams.close(runId, name);

      const delivered: Uint8Array[] = [];
      for await (const chunk of await streamer.streams.get(runId, name)) {
        delivered.push(chunk);
      }
      const page = await streamer.streams.getChunks(runId, name);
      for (const chunks of [delivered, page.data.map((c) => c.data)]) {
        expect(chunks).toHaveLength(3);
        for (const chunk of chunks) {
          expect(chunk).toBeInstanceOf(Uint8Array);
          expect(Buffer.isBuffer(chunk)).toBe(false);
        }
        expect(Array.from(chunks[0])).toEqual(Array.from(binary));
        expect(text(chunks[1])).toBe('from a buffer');
        expect(text(chunks[2])).toBe('héllo wörld 🌍');
      }
    });

    it('delivers large chunks in order across byte-bounded reads', async () => {
      const runId = newRunId();
      const name = newName('large');
      const sizes = [300_000, 10, 700_000, 5, 5, 600_000, 1];
      const chunks = sizes.map((size, i) => new Uint8Array(size).fill(65 + i));
      // A live reader first: it grows its batch on small chunks, then meets
      // large ones.
      const small = Array.from({ length: 200 }, (_, i) => `s${i}`);
      const stream = await streamer.streams.get(runId, name);
      await streamer.streams.writeMulti!(runId, name, small);
      await streamer.streams.writeMulti!(runId, name, chunks);
      await streamer.streams.close(runId, name);
      const delivered: Uint8Array[] = [];
      for await (const chunk of stream) delivered.push(chunk);
      expect(delivered.slice(0, 200).map(text)).toEqual(small);
      expect(delivered.slice(200).map((c) => [c.byteLength, c[0]])).toEqual(
        sizes.map((size, i) => [size, 65 + i])
      );
    });

    it('keeps an empty chunk in the index order without delivering it', async () => {
      const runId = newRunId();
      const name = newName('empty-chunk');
      await streamer.streams.writeMulti!(runId, name, ['a', '', 'b']);
      await streamer.streams.close(runId, name);
      expect(await readAll(await streamer.streams.get(runId, name))).toEqual([
        'a',
        'b',
      ]);
      expect(await readAll(await streamer.streams.get(runId, name, 2))).toEqual(
        ['b']
      );
      const page = await streamer.streams.getChunks(runId, name);
      expect(page.data.map((c) => c.index)).toEqual([0, 1, 2]);
    });
  });

  describe('in a World', () => {
    it('exposes the streams and ends open readers on World close', async () => {
      const world = createTestWorld();
      const runId = newRunId();
      await world.streams.write(runId, 'strm-world', 'a');
      const reader = (await world.streams.get(runId, 'strm-world')).getReader();
      expect(text((await reader.read()).value!)).toBe('a');
      const ended = expect(reader.read()).rejects.toThrow(/closed/);
      await world.close();
      await ended;
    });
  });
});
