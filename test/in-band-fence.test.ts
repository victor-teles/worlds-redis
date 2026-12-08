import { IN_BAND_SEQ_AT_RUN_CREATION } from '@workflow/world';
import { inBandFenceConformance } from '@workflow/world/test-support/in-band-fence-conformance.js';
import { afterAll } from 'vitest';
import { createTestWorld, newRunId, uniquePrefix } from './helpers.js';

// Two World instances over one key prefix: the fence must be shared.
const keyPrefix = uniquePrefix('fence');
const world = createTestWorld({ keyPrefix });
const second = createTestWorld({ keyPrefix });

afterAll(async () => {
  await world.close();
  await second.close();
});

inBandFenceConformance({
  name: 'better-world-redis',
  events: () => world.events,
  secondEvents: () => second.events,
  capabilities: () => world.capabilities,
  newRunId,
  atRunCreation: IN_BAND_SEQ_AT_RUN_CREATION,
  concurrentWriters: 12,
});
