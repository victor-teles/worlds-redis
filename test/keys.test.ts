import { afterAll, describe, expect, it } from 'vitest';
import { createKeys } from '../src/keys.js';
import { LUA_KEYS } from '../src/lua/keys.js';
import { userStreamName } from '../src/streamer.js';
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
  orchestration: ['wrun_A'],
  runCleanup: ['wrun_A'],
  runPurge: ['wrun_A'],
  runMessages: ['wrun_A'],
  runResumes: ['wrun_A'],
  runs: [],
  runsByStatus: ['running'],
  runsByName: ['workflow//./src/x//y'],
  runsByNameStatus: ['workflow//./src/x//y', 'running'],
  hooks: [],
  hookId: ['hook_1'],
  hookToken: ['tok:en with space'],
  startHook: ['wrun_A'],
  hookExpiry: [],
  runCleanups: [],
  runPurges: [],
  purgeBackfill: [],
  hookBackfill: [],
  retentionOn: [],
  runsFinished: [],
  runsKept: [],
  runsDeferred: [],
  runsDeleting: [],
  finishedBackfill: [],
  streamChunks: ['strm_1'],
  streamMeta: ['strm_1'],
  rate: ['$openai:gpt'],
  queueMessage: ['msg_1'],
  queueDue: [],
  queueDueByPrefix: ['__other_wkf_workflow_'],
  queueDueByDeployment: ['dpl_v1.2-x'],
  queueDueByDeploymentPrefix: ['dpl_v1.2-x', '__other_wkf_workflow_'],
  queueRepairCursor: [],
  queueRecovery: [],
  queueInflight: [],
  queueGateDrains: [],
  queueGate: ['wrun_A'],
  queueGateWaiting: ['wrun_A'],
  queueIdempotency: ['k:1'],
  queueParked: [],
  queueTargetHold: ['__other_wkf_workflow_'],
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

  it('build stream keys the same for canonical SDK user stream names', async () => {
    const keys = createKeys('pfx:a');
    const names = [
      userStreamName('wrun_01ABC'),
      userStreamName('wrun_01ABC', 'ünïcødé ✓ 🚀'),
      userStreamName('wrun_01ABC', '???>>>'),
      'strm_01ABC_system_abort',
    ];
    for (const stream of names) {
      for (const fn of [
        'streamChunks',
        'streamMeta',
        'wakeStreamChannel',
      ] as const) {
        const fromLua = await redis.eval(
          `${LUA_KEYS}\nK.init(ARGV[1])\nreturn K[ARGV[2]](ARGV[3])`,
          0,
          'pfx:a',
          fn,
          stream
        );
        expect(fromLua, `${fn}(${stream})`).toBe(keys[fn](stream));
      }
    }
  });
});
