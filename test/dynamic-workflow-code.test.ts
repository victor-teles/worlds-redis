import { afterAll, describe, expect, it } from 'vitest';
import { createTestRedis, newRunId } from './helpers.js';
import {
  createOf,
  event,
  expectRefusal,
  logOf,
  storageTestWorld,
} from './storage-helpers.js';

const world = storageTestWorld('dynamic');
const redis = createTestRedis();
const create = createOf(world);

afterAll(async () => {
  await world.close();
  await redis.quit();
});

const code = new Uint8Array([0x63, 0x6f, 0x64, 0x65]);
const creation = (extra: Record<string, unknown> = {}) => ({
  deploymentId: 'dpl_test',
  workflowName: 'dynamicWf',
  input: new Uint8Array([1]),
  dynamicWorkflowCode: code,
  ...extra,
});

describe('dynamicWorkflowCode', () => {
  it('declares dynamicWorkflowCode', () => {
    expect(world.capabilities?.dynamicWorkflowCode).toBe(true);
  });

  it('persists it from run_created onto the run, not the event', async () => {
    const runId = newRunId();
    const result = await create(
      runId,
      event('run_created', { eventData: creation() })
    );
    expect(result.run?.dynamicWorkflowCode).toEqual(code);
    expect(result.event?.eventData).not.toHaveProperty('dynamicWorkflowCode');

    expect((await world.runs.get(runId)).dynamicWorkflowCode).toEqual(code);
    expect(
      (await world.runs.get(runId, { resolveData: 'all' })).dynamicWorkflowCode
    ).toEqual(code);
    expect(
      await world.runs.get(runId, { resolveData: 'none' })
    ).not.toHaveProperty('dynamicWorkflowCode');

    // It stays with the run through its start.
    const started = await create(runId, event('run_started'));
    expect(started.run?.dynamicWorkflowCode).toEqual(code);
    const log = await logOf(world, runId);
    expect(log.events[0]?.eventData).not.toHaveProperty('dynamicWorkflowCode');
  });

  it('persists it from a resilient run_started', async () => {
    const runId = newRunId();
    const result = await create(
      runId,
      event('run_started', { eventData: creation() })
    );
    expect(result.run).toMatchObject({ status: 'running' });
    expect(result.run?.dynamicWorkflowCode).toEqual(code);
    expect((await world.runs.get(runId)).dynamicWorkflowCode).toEqual(code);
    const log = await logOf(world, runId);
    expect(log.types).toEqual(['run_created', 'run_started']);
    for (const stored of log.events) {
      expect(stored.eventData ?? {}).not.toHaveProperty('dynamicWorkflowCode');
    }
  });

  it('refuses a dynamicWorkflowCodeRef with a 400, writing nothing', async () => {
    const { dynamicWorkflowCode: _code, ...rest } = creation();
    await expectRefusal(
      world,
      redis,
      () =>
        create(
          newRunId(),
          event('run_created', {
            eventData: { ...rest, dynamicWorkflowCodeRef: 'ref_1' },
          })
        ),
      'WorkflowWorldError',
      { status: 400 }
    );
  });
});
