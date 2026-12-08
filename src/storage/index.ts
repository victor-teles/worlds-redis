import type { Storage } from '@workflow/world';
import type { WorldContext } from '../context.js';
import { createEventsStorage } from './events.js';
import { createHooksStorage } from './hooks.js';
import { createRunsStorage } from './runs.js';
import { createSnapshotsStorage } from './snapshots.js';
import { createStepsStorage } from './steps.js';

/** The World's storage: runs, steps, events, hooks and snapshots. */
export function createStorage(ctx: WorldContext): Storage {
  return {
    runs: createRunsStorage(ctx),
    steps: createStepsStorage(ctx),
    events: createEventsStorage(ctx),
    hooks: createHooksStorage(ctx),
    experimental_snapshots: createSnapshotsStorage(ctx),
  };
}
