import type { SnapshotMetadata, Storage } from '@workflow/world';
import {
  decodeSnapshotEnvelope,
  encodeSnapshotEnvelope,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { LUA_KEYS } from '../lua/keys.js';
import { LUA_RUN_EXPIRED } from '../lua/storage.js';
import {
  evalScriptBuffer,
  luaScript,
  unwrapReply,
  writeOnce,
} from '../redis.js';

/**
 * A snapshot holds the run's heap, so its input and everything computed
 * from it: once the run's payloads expired (`lua/retention.ts`), a save
 * stores nothing and a load finds nothing, decided in the same step as the
 * write or read. Send the tiny save guard with the write itself, so even
 * the first save after a Redis restart takes one round trip. Load replies
 * with an optional binary envelope.
 */
const SNAPSHOT_SAVE = `
if redis.call('HEXISTS', KEYS[1], 'expiredAt') == 1 or
   redis.call('HEXISTS', KEYS[2], 'expiredAt') == 1 then return 0 end
redis.call('SET', KEYS[3], ARGV[1])
return 1
`;

const SNAPSHOT_LOAD = luaScript(
  'snapshots.load',
  LUA_KEYS,
  LUA_RUN_EXPIRED,
  `
K.init(ARGV[1])
if run_expired(ARGV[2]) then return { 'ok' } end
local stored = redis.call('GET', K.snapshot(ARGV[2]))
if not stored then return { 'ok' } end
return { 'ok', stored }
`
);

/**
 * QuickJS VM snapshots: one envelope per run (metadata and bytes in one
 * blob, see `encodeSnapshotEnvelope`), replaced whole, so a heap image is
 * never paired with another suspension's cursor.
 */
export function createSnapshotsStorage(
  ctx: WorldContext
): NonNullable<Storage['experimental_snapshots']> {
  const { keys, redis } = ctx;
  return {
    async save(runId: string, data: Uint8Array, metadata: SnapshotMetadata) {
      const envelope = encodeSnapshotEnvelope(metadata, data);
      await writeOnce(
        'snapshots.save',
        redis.eval(
          SNAPSHOT_SAVE,
          3,
          keys.run(runId),
          keys.runPurge(runId),
          keys.snapshot(runId),
          Buffer.from(envelope.buffer, envelope.byteOffset, envelope.byteLength)
        )
      );
    },
    async load(runId: string) {
      const [stored] = unwrapReply(
        SNAPSHOT_LOAD,
        await evalScriptBuffer(redis, SNAPSHOT_LOAD, [], [keys.prefix, runId])
      ) as [Buffer | undefined];
      if (!stored) return null;
      // A blob that does not decode is a miss: the caller replays in full.
      const decoded = decodeSnapshotEnvelope(new Uint8Array(stored));
      if (!decoded) return null;
      return { metadata: decoded.metadata, data: new Uint8Array(decoded.data) };
    },
    async delete(runId: string) {
      await writeOnce('snapshots.delete', redis.del(keys.snapshot(runId)));
    },
  };
}
