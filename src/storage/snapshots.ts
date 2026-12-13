import type { SnapshotMetadata, Storage } from '@workflow/world';
import {
  decodeSnapshotEnvelope,
  encodeSnapshotEnvelope,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { writeOnce } from '../redis.js';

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
        redis.set(
          keys.snapshot(runId),
          Buffer.from(envelope.buffer, envelope.byteOffset, envelope.byteLength)
        )
      );
    },
    async load(runId: string) {
      const stored = await redis.getBuffer(keys.snapshot(runId));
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
