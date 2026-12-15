/**
 * Stream ownership: the SDK's trusted global names keep working, while
 * `checkedStreams` never returns bytes or metadata of a name the authorized
 * run does not exclusively own, even under concurrent writers.
 */
import { realpathSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterAll, beforeAll, describe, expect, inject, it, vi } from 'vitest';
import { resolveConfig } from '../src/config.js';
import { createKeys } from '../src/keys.js';
import { createConnections } from '../src/redis.js';
import { createStreamer, userStreamName } from '../src/streamer.js';
import { createTestRedis, newRunId, uniquePrefix } from './helpers.js';

const encoder = new TextEncoder();
const text = (chunk: Uint8Array) => new TextDecoder().decode(chunk);
/** The runtime may pass a run id it has not resolved yet. */
const promised = (id: Promise<string>) => id as unknown as string;
const denied = { code: 'STREAM_ACCESS_DENIED', status: 403 };
const conflict = { code: 'STREAM_OWNERSHIP_CONFLICT', status: 409 };

/** The installed SDK's own naming helper (not exported by package name). */
async function sdkStreamId(): Promise<
  (runId: string, namespace?: string) => string
> {
  // The `workflow` package's own `@workflow/core`, as the app would run it.
  const workflow = realpathSync(
    fileURLToPath(new URL('../node_modules/workflow/', import.meta.url))
  );
  const coreIndex = createRequire(join(workflow, 'package.json')).resolve(
    '@workflow/core'
  );
  const util = await import(
    pathToFileURL(join(dirname(coreIndex), 'util.js')).href
  );
  return util.getWorkflowRunStreamId;
}

/** One streamer on its own connections: a simulated process. */
function openStreamer(prefix: string) {
  const config = resolveConfig({ url: inject('redisUrl'), keyPrefix: prefix });
  const connections = createConnections(config);
  const streamer = createStreamer({
    config,
    redis: connections.redis,
    keys: createKeys(prefix),
    signals: connections.signals,
    now: () => Date.now(),
  });
  return {
    streamer,
    redis: connections.redis,
    raw: streamer.streams,
    checked: streamer.checkedStreams,
    async close() {
      await streamer.close();
      await connections.close();
    },
  };
}

async function readAll(stream: ReadableStream<Uint8Array>): Promise<string[]> {
  const out: string[] = [];
  for await (const chunk of stream) out.push(text(chunk));
  return out;
}

function startSignal() {
  let release!: () => void;
  const started = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { started, release };
}

describe('stream ownership', () => {
  const prefix = uniquePrefix('stream-own');
  const keys = createKeys(prefix);
  const redis = createTestRedis();
  const opened: ReturnType<typeof openStreamer>[] = [];
  const open = () => {
    const instance = openStreamer(prefix);
    opened.push(instance);
    return instance;
  };
  // Two processes: `a` acts for the owner, `b` for another run.
  const a = open();
  const b = open();

  const subscribers = async (name: string) => {
    const reply = (await redis.pubsub(
      'NUMSUB',
      keys.wakeStreamChannel(name)
    )) as [string, number];
    return Number(reply[1]);
  };
  const stored = (name: string) => redis.lrange(keys.streamChunks(name), 0, -1);
  const registered = (runId: string) =>
    redis.smembers(keys.runStreams(runId)).then((names) => names.sort());

  afterAll(async () => {
    for (const instance of opened) await instance.close();
    await redis.quit();
  });

  describe('canonical names', () => {
    let sdk: (runId: string, namespace?: string) => string;
    beforeAll(async () => {
      sdk = await sdkStreamId();
    });

    it('match the installed SDK for every run id and namespace shape', () => {
      const runIds = [
        newRunId(),
        'wrun_A',
        'run-without-prefix',
        'x_wrun_y',
        'wrun_wrun_twice',
        'wrun_A_user',
      ];
      const namespaces = [
        undefined,
        '',
        'logs',
        'a b_c/d',
        'ünïcødé ✓ 🚀',
        '\uD800',
        '???>>>',
      ];
      for (const runId of runIds) {
        for (const namespace of namespaces) {
          expect(userStreamName(runId, namespace)).toBe(sdk(runId, namespace));
        }
      }
    });

    it('lists the run’s own namespaces, decoded, including Unicode ones', async () => {
      const run = newRunId();
      const other = newRunId();
      await a.raw.write(run, sdk(run), 'default');
      await a.raw.write(run, sdk(run, 'ünïcødé ✓ 🚀'), 'u');
      await a.raw.write(run, sdk(run, '???>>>'), 'q');
      // Registered under the run but not canonical for it, or not its own.
      await a.raw.write(run, `${sdk(run)}_!!`, 'x');
      await a.raw.write(run, 'strm_system_thing', 'x');
      await b.raw.write(other, sdk(other), 'o');
      await b.raw.write(other, sdk(run, 'shared'), 'o');
      await a.raw.write(run, sdk(run, 'shared'), 'r');

      const entries = await a.checked.list(run);
      expect(entries).toEqual(
        [
          { name: sdk(run), namespace: undefined },
          { name: sdk(run, 'ünïcødé ✓ 🚀'), namespace: 'ünïcødé ✓ 🚀' },
          { name: sdk(run, '???>>>'), namespace: '???>>>' },
        ].sort((x, y) => (x.name < y.name ? -1 : 1))
      );
      expect(
        await a.checked.getChunks(run, { namespace: 'ünïcødé ✓ 🚀' })
      ).toMatchObject({ data: [{ index: 0, data: encoder.encode('u') }] });
      // Listing pins nothing.
      expect((await a.streamer.streamOwnership(sdk(run))).pinned).toBe(false);
    });
  });

  describe('trusted raw access', () => {
    it('keeps reads, writes, close, negative offsets and pages unchanged', async () => {
      const run = newRunId();
      const name = userStreamName(run);
      await a.raw.writeMulti!(run, name, ['a', 'b', 'c']);
      await a.raw.write(run, name, new Uint8Array([0, 255]));
      await a.raw.close(run, name);
      expect(await readAll(await b.raw.get(run, name, -2))).toEqual([
        'c',
        text(new Uint8Array([0, 255])),
      ]);
      expect(await b.raw.getInfo(run, name)).toEqual({
        tailIndex: 3,
        done: true,
      });
      expect(await b.raw.list(run)).toEqual([name]);
      // Any run id may read a global name: the raw path is trusted.
      const page = await b.raw.getChunks(newRunId(), name, { limit: 2 });
      expect(page.data.map((c) => text(c.data))).toEqual(['a', 'b']);
      expect(await a.streamer.streamOwnership(name)).toEqual({
        state: 'exclusive',
        owner: run,
        pinned: false,
      });
    });

    it('marks a name shared for good when a second run writes it', async () => {
      const runA = newRunId();
      const runB = newRunId();
      const name = userStreamName(runA);
      await a.raw.write(runA, name, 'a1');
      const shared = userStreamName(runA, 'shared');
      await a.raw.write(runA, shared, 'a1');
      await b.raw.write(runB, shared, 'b1');
      await a.raw.write(runA, shared, 'a2');
      expect(await stored(shared)).toEqual(['a1', 'b1', 'a2']);
      expect(await a.streamer.streamOwnership(shared)).toEqual({
        state: 'shared',
        owner: runA,
        pinned: false,
      });
      // The SDK contract: both runs list it, raw reads see everything.
      expect(await a.raw.list(runA)).toContain(shared);
      expect(await a.raw.list(runB)).toEqual([shared]);
      expect(
        (await a.raw.getChunks(runB, shared)).data.map((c) => text(c.data))
      ).toEqual(['a1', 'b1', 'a2']);

      // A checked reader sees nothing of it.
      await expect(
        a.checked.getChunks(runA, { namespace: 'shared' })
      ).rejects.toMatchObject({ ...denied, reason: 'shared' });
      await expect(
        a.checked.getInfo(runA, { namespace: 'shared' })
      ).rejects.toMatchObject(denied);
      await expect(
        a.checked.get(runA, { namespace: 'shared' })
      ).rejects.toMatchObject(denied);
      await expect(
        a.checked.get(runA, { namespace: 'shared', startIndex: -1 })
      ).rejects.toMatchObject(denied);
      expect(await a.checked.list(runA)).toEqual([
        { name, namespace: undefined },
      ]);
      // Later owner-only writes never make it exclusive again.
      await a.raw.write(runA, shared, 'a3');
      expect((await a.streamer.streamOwnership(shared)).state).toBe('shared');
    });

    it('keeps system, abort and health stream names working', async () => {
      const run = newRunId();
      const abort = 'strm_01ABORT_system_abort';
      await a.raw.write(run, abort, 'abort');
      await a.raw.close(run, abort);
      // The abort stream of a signal can be written by another run too.
      const health = `wrun_health_${Date.now()}`;
      const healthName = `strm_health_${Date.now()}`;
      await b.raw.write(health, healthName, 'ok');
      await b.raw.close(health, healthName);
      expect(await readAll(await a.raw.get(newRunId(), abort))).toEqual([
        'abort',
      ]);
      expect(await readAll(await a.raw.get(health, healthName))).toEqual([
        'ok',
      ]);
      // A checked reader can only name the run's own user streams.
      expect(await a.checked.list(run)).toEqual([]);
      expect(await a.checked.getInfo(run)).toEqual({
        tailIndex: -1,
        done: false,
      });
    });
  });

  describe('checked reads', () => {
    it('reads the owner’s stream with negative offsets, pages and info, then pins it', async () => {
      const run = newRunId();
      const name = userStreamName(run, 'out');
      await a.raw.writeMulti!(run, name, ['0', '1', '2', '3', '4']);
      expect(
        await readAll(
          await (async () => {
            const stream = await b.checked.get(run, {
              namespace: 'out',
              startIndex: -2,
            });
            await a.raw.close(run, name);
            return stream;
          })()
        )
      ).toEqual(['3', '4']);
      const first = await b.checked.getChunks(run, {
        namespace: 'out',
        limit: 2,
      });
      expect(first.data.map((c) => c.index)).toEqual([0, 1]);
      const next = await b.checked.getChunks(run, {
        namespace: 'out',
        limit: 2,
        cursor: first.cursor!,
      });
      expect(next.data.map((c) => text(c.data))).toEqual(['2', '3']);
      expect(await b.checked.getInfo(run, { namespace: 'out' })).toEqual({
        tailIndex: 4,
        done: true,
      });
      expect(await a.streamer.streamOwnership(name)).toEqual({
        state: 'exclusive',
        owner: run,
        pinned: true,
      });
    });

    it('denies a name another run wrote first, without pinning it', async () => {
      const owner = newRunId();
      const intruder = newRunId();
      const name = userStreamName(owner);
      await b.raw.write(intruder, name, 'secret');
      await expect(a.checked.getChunks(owner)).rejects.toMatchObject({
        ...denied,
        reason: 'owner',
      });
      await expect(a.checked.getInfo(owner)).rejects.toMatchObject(denied);
      await expect(a.checked.get(owner)).rejects.toMatchObject(denied);
      expect(await a.checked.list(owner)).toEqual([]);
      expect((await a.streamer.streamOwnership(name)).pinned).toBe(false);
      // A checked write by the canonical run is refused too: nothing changes.
      await expect(a.checked.write(owner, 'mine')).rejects.toMatchObject(
        conflict
      );
      await expect(a.checked.close(owner)).rejects.toMatchObject(conflict);
      expect(await stored(name)).toEqual(['secret']);
      expect(await registered(owner)).toEqual([]);
      expect(await redis.hget(keys.streamMeta(name), 'done')).toBeNull();
    });

    it('rejects run IDs that collapse to the same UTF-8 bytes', async () => {
      const prefix = newRunId();
      const lossy = `${prefix}\uD800`;
      // A trusted writer may have stored a malformed ID before this check.
      await a.raw.write(lossy, userStreamName(lossy), 'private');
      for (const id of [lossy, `${prefix}\uD801`, `${prefix}\uFFFD`]) {
        const invalid = { code: 'INVALID_ARGUMENT' };
        await expect(b.checked.getChunks(id)).rejects.toMatchObject(invalid);
        await expect(b.checked.list(id)).rejects.toMatchObject(invalid);
        await expect(b.checked.write(id, 'other')).rejects.toMatchObject(
          invalid
        );
      }
      const unicode = `${prefix}🚀`;
      await a.checked.write(unicode, 'valid');
      expect((await b.checked.getChunks(unicode)).data).toHaveLength(1);
    });

    it('keeps similar run ids apart', async () => {
      const run = newRunId();
      const similar = [`${run}0`, run.slice(0, -1), run.toLowerCase()];
      await a.raw.write(run, userStreamName(run), 'mine');
      for (const other of similar) {
        await expect(a.checked.getChunks(other)).resolves.toEqual({
          data: [],
          cursor: null,
          hasMore: false,
          done: false,
        });
        expect(await a.checked.list(other)).toEqual([]);
      }
      // A similar id has its own canonical name and reads only that one.
      const name = userStreamName(run);
      await b.raw.write(similar[0]!, userStreamName(similar[0]!), 'x');
      expect(name).not.toBe(userStreamName(similar[0]!));
      await expect(a.checked.getChunks(similar[0]!)).resolves.toMatchObject({
        data: [{ data: encoder.encode('x') }],
      });
    });

    it('reports an absent run or name as empty and open, pinning nothing', async () => {
      const run = newRunId();
      expect(await a.checked.getInfo(run)).toEqual({
        tailIndex: -1,
        done: false,
      });
      expect(await a.checked.getChunks(run)).toEqual({
        data: [],
        cursor: null,
        hasMore: false,
        done: false,
      });
      expect(await a.checked.list(run)).toEqual([]);
      expect(await a.streamer.streamOwnership(userStreamName(run))).toEqual({
        state: 'absent',
        owner: undefined,
        pinned: false,
      });
      // Nothing was created: another run can still take the name.
      await b.raw.write(newRunId(), userStreamName(run), 'x');
      await expect(a.checked.getInfo(run)).rejects.toMatchObject(denied);
    });

    it('rejects a missing run id or a non-string namespace before Redis', async () => {
      await expect(a.checked.getInfo('')).rejects.toMatchObject({
        status: 400,
      });
      await expect(
        a.checked.getInfo(newRunId(), { namespace: 1 as unknown as string })
      ).rejects.toMatchObject({ status: 400 });
      await expect(
        a.checked.write(undefined as unknown as string, 'x')
      ).rejects.toMatchObject({ status: 400 });
    });
  });

  describe('pins', () => {
    it('refuses raw writes and closes by other runs once a checked read proved the owner', async () => {
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner);
      await a.raw.write(owner, name, 'a1');
      await b.checked.getInfo(owner);

      await expect(b.raw.write(other, name, 'b1')).rejects.toMatchObject({
        ...conflict,
        reason: 'pinned',
      });
      await expect(
        b.raw.writeMulti!(other, name, ['b2', 'b3'])
      ).rejects.toMatchObject(conflict);
      await expect(b.raw.close(other, name)).rejects.toMatchObject(conflict);
      expect(await stored(name)).toEqual(['a1']);
      expect(await registered(other)).toEqual([]);
      expect(await redis.hget(keys.streamMeta(name), 'done')).toBeNull();

      // The owner's raw SDK writes and close still work.
      await a.raw.write(owner, name, 'a2');
      await a.raw.close(owner, name);
      expect(await readAll(await b.checked.get(owner))).toEqual(['a1', 'a2']);
      // Closed and pinned: another run is still refused, not silently ok.
      await expect(b.raw.write(other, name, 'late')).rejects.toMatchObject(
        conflict
      );
    });

    it('lets a checked writer create a pinned name and refuses checked writes elsewhere', async () => {
      const owner = newRunId();
      await a.checked.writeMulti(owner, ['x', 'y'], { namespace: 'n' });
      await a.checked.write(owner, 'z', { namespace: 'n' });
      await a.checked.close(owner, { namespace: 'n' });
      const name = userStreamName(owner, 'n');
      expect(await a.streamer.streamOwnership(name)).toEqual({
        state: 'exclusive',
        owner,
        pinned: true,
      });
      await expect(b.raw.write(newRunId(), name, 'no')).rejects.toMatchObject(
        conflict
      );
      expect(await readAll(await b.raw.get(owner, name))).toEqual([
        'x',
        'y',
        'z',
      ]);
      expect(await a.raw.list(owner)).toEqual([name]);

      // A shared name refuses checked writes, which change nothing.
      const shared = userStreamName(owner, 'shared');
      await a.raw.write(owner, shared, '1');
      await b.raw.write(newRunId(), shared, '2');
      await expect(
        a.checked.write(owner, '3', { namespace: 'shared' })
      ).rejects.toMatchObject({ ...conflict, reason: 'shared' });
      expect(await stored(shared)).toEqual(['1', '2']);
    });
  });

  describe('legacy and contradicted markers', () => {
    it('treats metadata from before ownership as unknown, for good', async () => {
      const run = newRunId();
      const name = userStreamName(run);
      // What the previous version stored: chunks, `runId`, no ownership.
      await redis.rpush(keys.streamChunks(name), 'old');
      await redis.hset(keys.streamMeta(name), 'runId', run);
      await redis.sadd(keys.runStreams(run), name);

      expect((await a.streamer.streamOwnership(name)).state).toBe('unknown');
      await expect(a.checked.getChunks(run)).rejects.toMatchObject({
        ...denied,
        reason: 'unknown',
      });
      await expect(a.checked.get(run)).rejects.toMatchObject(denied);
      expect(await a.checked.list(run)).toEqual([]);
      await expect(a.checked.write(run, 'x')).rejects.toMatchObject(conflict);
      // Raw SDK access still works and keeps it unknown.
      await a.raw.write(run, name, 'new');
      await b.raw.write(newRunId(), name, 'other');
      expect((await a.streamer.streamOwnership(name)).state).toBe('unknown');
      expect(await stored(name)).toEqual(['old', 'new', 'other']);
    });

    it('treats a closed legacy stream with no chunks as unknown', async () => {
      const run = newRunId();
      const name = userStreamName(run);
      await redis.hset(keys.streamMeta(name), 'runId', run, 'done', '1');
      await expect(a.checked.getInfo(run)).rejects.toMatchObject(denied);
    });

    it('fails closed when an older writer appends behind the markers', async () => {
      const owner = newRunId();
      const old = newRunId();
      const name = userStreamName(owner);
      await a.raw.write(owner, name, 'a1');
      // An older writer: RPUSH and register itself, no ownership fields;
      // then the owner, also old, re-registers. Only `len` is left behind.
      await redis.rpush(keys.streamChunks(name), 'foreign');
      await redis.hset(keys.streamMeta(name), 'runId', old);
      await redis.hset(keys.streamMeta(name), 'runId', owner);
      expect((await a.streamer.streamOwnership(name)).state).toBe('shared');
      await expect(a.checked.getChunks(owner)).rejects.toMatchObject(denied);
      // The next new write records it as shared for good.
      await a.raw.write(owner, name, 'a2');
      expect(await redis.hget(keys.streamMeta(name), 'access')).toBe('shared');
      await expect(a.checked.getChunks(owner)).rejects.toMatchObject(denied);
    });

    it('fails closed when an older writer only closes a stream behind the markers', async () => {
      const owner = newRunId();
      const old = newRunId();
      const name = userStreamName(owner);
      await a.raw.write(owner, name, 'a1');
      // An older foreign close appends nothing, so `len` still agrees:
      // only the registered run id shows that another run touched it.
      await redis.hset(keys.streamMeta(name), 'runId', old, 'done', '1');
      expect((await a.streamer.streamOwnership(name)).state).toBe('shared');
      await expect(a.checked.getChunks(owner)).rejects.toMatchObject(denied);
      expect(await a.checked.list(owner)).toEqual([]);
    });

    it('refuses a marker from a newer format', async () => {
      const run = newRunId();
      const name = userStreamName(run);
      await a.raw.write(run, name, 'a');
      await redis.hset(keys.streamMeta(name), 'access', 'future');
      await expect(a.raw.write(run, name, 'b')).rejects.toMatchObject({
        ...conflict,
        reason: 'unsupported',
      });
      await expect(a.checked.getInfo(run)).rejects.toMatchObject(denied);
      expect(await stored(name)).toEqual(['a']);
    });
  });

  describe('pending readers', () => {
    it('wait for the first writer, then pin the owner before delivery', async () => {
      const owner = newRunId();
      const name = userStreamName(owner);
      const reader = await b.checked.get(owner);
      await expect.poll(() => subscribers(name)).toBeGreaterThan(0);
      expect((await a.streamer.streamOwnership(name)).state).toBe('absent');
      const all = readAll(reader);
      await a.raw.write(owner, name, 'first');
      await expect
        .poll(async () => (await a.streamer.streamOwnership(name)).pinned)
        .toBe(true);
      await expect(b.raw.write(newRunId(), name, 'x')).rejects.toMatchObject(
        conflict
      );
      await a.raw.close(owner, name);
      expect(await all).toEqual(['first']);
      await expect.poll(() => subscribers(name)).toBe(0);
    });

    it('error without bytes when another run writes first, and unsubscribe', async () => {
      const owner = newRunId();
      const name = userStreamName(owner);
      const reader = (await b.checked.get(owner)).getReader();
      const pending = reader.read();
      await a.raw.write(newRunId(), name, 'not yours');
      await expect(pending).rejects.toMatchObject(denied);
      await expect.poll(() => subscribers(name)).toBe(0);
    });

    it('recheck on every wake and stop at the first foreign write', async () => {
      const owner = newRunId();
      const name = userStreamName(owner, 'live');
      // Written before the reader: not pinned until the first read.
      const reader = (
        await b.checked.get(owner, { namespace: 'live' })
      ).getReader();
      await a.raw.write(owner, name, 'a1');
      expect(text((await reader.read()).value!)).toBe('a1');
      // Pinned by that read: a foreign write is refused, the reader goes on.
      await expect(b.raw.write(newRunId(), name, 'x')).rejects.toMatchObject(
        conflict
      );
      await a.raw.write(owner, name, 'a2');
      expect(text((await reader.read()).value!)).toBe('a2');
      await reader.cancel();
      await expect.poll(() => subscribers(name)).toBe(0);
    });

    it('detach on cancel before any write', async () => {
      const owner = newRunId();
      const name = userStreamName(owner);
      const reader = (await a.checked.get(owner)).getReader();
      const pending = reader.read();
      expect(await subscribers(name)).toBe(1);
      await reader.cancel();
      expect((await pending).done).toBe(true);
      await expect.poll(() => subscribers(name)).toBe(0);
      expect((await a.streamer.streamOwnership(name)).state).toBe('absent');
    });

    it('error when the streamer closes', async () => {
      const own = openStreamer(prefix);
      const reader = (await own.checked.get(newRunId())).getReader();
      const pending = expect(reader.read()).rejects.toThrow(/closed/);
      await own.close();
      await pending;
      await expect(own.checked.get(newRunId())).rejects.toThrow(/closed/);
    });
  });

  describe('races', () => {
    it('never delivers another run’s bytes when a first read races a foreign writer', async () => {
      for (let i = 0; i < 25; i++) {
        const owner = newRunId();
        const other = newRunId();
        const name = userStreamName(owner);
        await a.raw.write(owner, name, 'owner');
        const { started, release } = startSignal();
        const read = (async () => {
          await started;
          return b.checked.getChunks(owner);
        })();
        const write = (async () => {
          await started;
          return a.raw.write(other, name, 'foreign');
        })();
        release();
        const [r, w] = await Promise.allSettled([read, write]);
        if (r.status === 'fulfilled') {
          // The read pinned first: the foreign writer lost and was refused.
          expect(r.value.data.map((c) => text(c.data))).toEqual(['owner']);
          expect(w.status).toBe('rejected');
          expect(await stored(name)).toEqual(['owner']);
        } else {
          // The foreign writer won: the read failed closed.
          expect(r.reason).toMatchObject(denied);
          expect(w.status).toBe('fulfilled');
          await expect(b.checked.getChunks(owner)).rejects.toMatchObject(
            denied
          );
        }
      }
    });

    it('gives a name to exactly one of two concurrent first writers', async () => {
      for (let i = 0; i < 10; i++) {
        const owner = newRunId();
        const other = newRunId();
        const name = userStreamName(owner);
        const { started, release } = startSignal();
        const writes = [
          (async () => {
            await started;
            return a.checked.write(owner, 'mine');
          })(),
          (async () => {
            await started;
            return b.raw.write(other, name, 'theirs');
          })(),
        ];
        release();
        const [mine, theirs] = await Promise.allSettled(writes);
        // Exactly one of the two writers to `name` lands.
        expect(
          [mine, theirs].filter((s) => s.status === 'fulfilled')
        ).toHaveLength(1);
        const ownership = await a.streamer.streamOwnership(name);
        expect(ownership.state).toBe('exclusive');
        if (mine.status === 'fulfilled') {
          expect(ownership).toMatchObject({ owner, pinned: true });
          expect(await stored(name)).toEqual(['mine']);
          expect(await registered(other)).toEqual([]);
        } else {
          expect(ownership).toMatchObject({ owner: other, pinned: false });
          await expect(a.checked.getChunks(owner)).rejects.toMatchObject(
            denied
          );
        }
      }
    });

    it('refuses a conflicting write that lands between the Redis read and local delivery', async () => {
      const reader = open();
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner);
      await a.raw.write(owner, name, 'a1');
      const buffered = reader.redis as unknown as {
        evalshaBuffer: (...args: unknown[]) => Promise<unknown>;
      };
      const original = buffered.evalshaBuffer.bind(reader.redis);
      let intruded: PromiseSettledResult<void> | undefined;
      const spy = vi
        .spyOn(buffered, 'evalshaBuffer')
        .mockImplementation(async (...args: unknown[]) => {
          const reply = await original(...args);
          if (!intruded) {
            [intruded] = await Promise.allSettled([
              b.raw.write(other, name, 'foreign'),
            ]);
          }
          return reply;
        });
      try {
        const stream = (await reader.checked.get(owner)).getReader();
        expect(text((await stream.read()).value!)).toBe('a1');
        expect(intruded).toMatchObject({
          status: 'rejected',
          reason: conflict,
        });
        await a.raw.write(owner, name, 'a2');
        await a.raw.close(owner, name);
        const rest: string[] = [];
        for (;;) {
          const { done, value } = await stream.read();
          if (done) break;
          rest.push(text(value));
        }
        expect(rest).toEqual(['a2']);
        expect(await stored(name)).toEqual(['a1', 'a2']);
      } finally {
        spy.mockRestore();
      }
    });

    it('keeps the check across a reconnect of the reading process', async () => {
      const reader = open();
      const owner = newRunId();
      const name = userStreamName(owner);
      await a.raw.write(owner, name, 'a1');
      const stream = (await reader.checked.get(owner)).getReader();
      expect(text((await stream.read()).value!)).toBe('a1');
      const id = await reader.redis.client('ID');
      await redis.client('KILL', 'ID', String(id));
      await expect(
        b.raw.write(newRunId(), name, 'foreign')
      ).rejects.toMatchObject(conflict);
      await a.raw.write(owner, name, 'a2');
      expect(text((await stream.read()).value!)).toBe('a2');
      await stream.cancel();
    });
  });

  describe('write lanes', () => {
    it('never sends a checked write in a raw append of the same run', async () => {
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner);
      // Another run owns the name, unpinned: raw writes from `owner` are
      // accepted (and turn it shared), checked ones must be refused.
      await b.raw.write(other, name, 'b0');
      const settled = await Promise.allSettled([
        a.raw.write(owner, name, 'raw1'),
        a.checked.write(owner, 'checked'),
        a.raw.write(owner, name, 'raw2'),
        a.checked.close(owner),
      ]);
      expect(settled.map((s) => s.status)).toEqual([
        'fulfilled',
        'rejected',
        'fulfilled',
        'rejected',
      ]);
      expect((settled[1] as PromiseRejectedResult).reason).toMatchObject(
        conflict
      );
      expect(await stored(name)).toEqual(['b0', 'raw1', 'raw2']);
      expect(await redis.hget(keys.streamMeta(name), 'done')).toBeNull();
    });

    it('never lists a name another run re-created under a stale registration', async () => {
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner, 'stale');
      await a.raw.write(owner, name, 'mine');
      // The name is removed and written again by another run: `owner` is
      // still registered for it, but no longer owns it.
      await redis.del(keys.streamMeta(name), keys.streamChunks(name));
      await b.raw.write(other, name, 'theirs');
      expect(await registered(owner)).toContain(name);
      expect(await a.checked.list(owner)).toEqual([]);
      await expect(
        a.checked.getChunks(owner, { namespace: 'stale' })
      ).rejects.toMatchObject(denied);
    });

    it('settles a cross-run batch per run: a refused run never blocks or reorders the owner', async () => {
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner);
      await a.checked.write(owner, 'a0');
      const writes = [
        a.raw.write(owner, name, 'a1'),
        a.raw.write(other, name, 'b1'),
        a.raw.writeMulti!(owner, name, ['a2', 'a3']),
        a.raw.write(other, name, 'b2'),
        a.raw.close(other, name),
        a.raw.write(owner, name, 'a4'),
        a.raw.close(owner, name),
      ];
      const settled = await Promise.allSettled(writes);
      expect(settled.map((s) => s.status)).toEqual([
        'fulfilled',
        'rejected',
        'fulfilled',
        'rejected',
        'rejected',
        'fulfilled',
        'fulfilled',
      ]);
      expect(await stored(name)).toEqual(['a0', 'a1', 'a2', 'a3', 'a4']);
      expect(await registered(other)).toEqual([]);
      expect(await readAll(await b.checked.get(owner))).toEqual([
        'a0',
        'a1',
        'a2',
        'a3',
        'a4',
      ]);
    });

    it('records the resolved owner of a promised run id and refuses a promise for another run', async () => {
      const owner = newRunId();
      const other = newRunId();
      const name = userStreamName(owner);
      let resolveOwner!: (id: string) => void;
      const ownerId = new Promise<string>((resolve) => {
        resolveOwner = resolve;
      });
      const first = a.raw.write(promised(ownerId), name, 'p1');
      const second = a.raw.write(owner, name, 'p2');
      // Nothing lands before the first run id resolves.
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(await stored(name)).toEqual([]);
      resolveOwner(owner);
      await Promise.all([first, second]);
      expect(await a.streamer.streamOwnership(name)).toMatchObject({
        state: 'exclusive',
        owner,
      });
      await b.checked.getInfo(owner);

      // Resolves to another run on a pinned name: refused, nothing changes.
      await expect(
        a.raw.write(promised(Promise.resolve(other)), name, 'x')
      ).rejects.toMatchObject(conflict);
      // A rejected run id writes nothing and does not block the lane.
      const failed = a.raw.write(
        promised(Promise.reject(new Error('no run'))),
        name,
        'y'
      );
      const after = a.raw.write(owner, name, 'p3');
      await expect(failed).rejects.toThrow('no run');
      await after;
      expect(await stored(name)).toEqual(['p1', 'p2', 'p3']);
      expect(await registered(other)).toEqual([]);
    });
  });
});
