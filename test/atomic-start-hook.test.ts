import {
  START_HOOK_CANDIDATE_MAX_AGE_MS,
  startHookId,
  ulidToDate,
} from '@workflow/world';
import { atomicStartHookConformance } from '@workflow/world/test-support/atomic-start-hook-conformance.js';
import { afterAll, vi } from 'vitest';
import { createKeys } from '../src/keys.js';
import {
  createTestRedis,
  createTestWorld,
  newRunId,
  uniquePrefix,
} from './helpers.js';

// Two World instances over one key prefix: racing copies of a start come
// from different instances, as the direct and queued writes do.
const keyPrefix = uniquePrefix('start-hook');
const world = createTestWorld({ keyPrefix });
const second = createTestWorld({ keyPrefix });
const redis = createTestRedis();
const keys = createKeys(keyPrefix);

afterAll(async () => {
  vi.useRealTimers();
  await world.close();
  await second.close();
  await redis.quit();
});

/**
 * The admission decision of a candidate accepted without its run: a state
 * this World's one-script admission never leaves (decision, run and start
 * hook are one write), staged here so the contract's orphan rules, which
 * `S.token_is_live`, `decide_start_hook` and the `run_cancelled` and
 * `hook_received` handlers implement, are checked too.
 */
async function stageAcceptedDecision(runId: string, token: string) {
  const candidateMs = ulidToDate(runId.slice('wrun_'.length))?.getTime() ?? 0;
  await redis.hset(keys.startHook(runId), {
    decision: 'accepted',
    token,
    until: String(candidateMs + START_HOOK_CANDIDATE_MAX_AGE_MS),
  });
  await redis.hset(keys.hookToken(token), {
    runId,
    hookId: startHookId(runId),
  });
}

atomicStartHookConformance({
  name: 'better-world-redis',
  storage: () => world,
  secondEvents: () => second.events,
  capabilities: () => world.capabilities,
  newRunId,
  concurrentCandidates: 12,
  // Storage scripts take the World clock as an argument (D10): faking
  // `Date` moves it, for admission and for hook retention alike.
  advanceClock: (ms) => {
    if (ms === 0) {
      vi.useRealTimers();
      return;
    }
    const target = Date.now() + ms;
    vi.useFakeTimers({ toFake: ['Date'], shouldAdvanceTime: true });
    vi.setSystemTime(target);
  },
  retentionReadsAdvanceClock: true,
  // A claim with no start hook entity yet: not a Hook, so not found.
  stageUnacknowledgedClaim: async (runId, token) => {
    await stageAcceptedDecision(runId, token);
  },
  // An accepted candidate whose start hook exists but whose run does not.
  stageAcceptedRowlessCandidate: async (runId, token) => {
    await stageAcceptedDecision(runId, token);
    const hookId = startHookId(runId);
    await redis.hset(keys.hook(runId, hookId), {
      token,
      createdAt: String(Date.now()),
      specVersion: '9',
      isWebhook: '0',
      isSystem: '0',
    });
    await redis.set(keys.hookId(hookId), runId);
    await redis.zadd(keys.hooks(), 0, hookId);
    await redis.zadd(keys.runHooks(runId), 0, hookId);
  },
});
