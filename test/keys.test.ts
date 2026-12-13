import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
import { LUA_KEYS } from '../src/lua/keys.js';
import { createTestRedis } from './helpers.js';

// Every Keys function, with sample arguments (including separators that a
// careless Lua port could mangle).
const SAMPLES: Record<string, string[]> = {
  receipt: ['op_123'],
  run: ['wrun_A'],
  events: ['wrun_A'],
  eventData: ['wrun_A'],
  correlation: ['wrun_A', 'step_01:x'],
  created: ['wrun_A'],
  step: ['wrun_A', 'step_1'],
  steps: ['wrun_A'],
  wait: ['wrun_A', 'wait_1'],
  waits: ['wrun_A'],
  hook: ['wrun_A', 'hook_1'],
  runHooks: ['wrun_A'],
  resume: ['wrun_A', 'res_1'],
  claimed: ['wrun_A', 'hook_1'],
  snapshot: ['wrun_A'],
  runStreams: ['wrun_A'],
  runs: [],
  runsByStatus: ['running'],
  runsByName: ['workflow//./src/x//y'],
  runsByNameStatus: ['workflow//./src/x//y', 'running'],
  hooks: [],
  hookId: ['hook_1'],
  hookToken: ['tok:en with space'],
  startHook: ['wrun_A'],
  streamChunks: ['strm_1'],
  streamMeta: ['strm_1'],
  rate: ['$openai:gpt'],
  queueMessage: ['msg_1'],
  queueDue: [],
  queueInflight: [],
  queueGate: ['wrun_A'],
  queueGateWaiting: ['wrun_A'],
  queueIdempotency: ['k:1'],
  queueAuthKey: [],
  wakeQueueChannel: [],
  wakeRunChannel: ['wrun_A'],
  wakeStreamChannel: ['strm_1'],
};

describe('key names', () => {
  const redis = createTestRedis();
  afterAll(async () => {
    await redis.quit();
  });

  it('are built the same in TypeScript and Lua', async () => {
    const keys = createKeys('pfx:a');
    const names = Object.keys(keys).filter((name) => name !== 'prefix');
    expect(names.sort()).toEqual(Object.keys(SAMPLES).sort());
    for (const name of names) {
      const args = SAMPLES[name]!;
      const fromTs = (
        keys as unknown as Record<string, (...a: string[]) => string>
      )[name]!(...args);
      const fromLua = await redis.eval(
        `${LUA_KEYS}\nK.init(ARGV[1])\nreturn K[ARGV[2]](unpack(ARGV, 3))`,
        0,
        'pfx:a',
        name,
        ...args
      );
      expect(fromLua, name).toBe(fromTs);
    }
  });
});
