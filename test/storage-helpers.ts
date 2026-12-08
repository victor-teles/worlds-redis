import type {
  AnyEventRequest,
  CreateEventParams,
  EventResult,
} from '@workflow/world';
import {
  eventIdToSlot,
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import type { Redis } from 'ioredis';
import { expect } from 'vitest';
import type { RedisWorld } from '../src/index.js';
import { createTestWorld, newRunId, uniquePrefix } from './helpers.js';

/** `create` without its overloads, so a test can send any request. */
export type CreateAny = (
  runId: string | null,
  data: AnyEventRequest,
  params?: CreateEventParams
) => Promise<EventResult>;

export function createOf(world: RedisWorld): CreateAny {
  return world.events.create as CreateAny;
}

export const event = (
  eventType: string,
  rest: Record<string, unknown> = {}
): AnyEventRequest => ({ eventType, ...rest }) as AnyEventRequest;

/**
 * Every key under the World's prefix with its serialized value. Two equal
 * states mean nothing under the prefix was written in between: the log, the
 * counters, every entity and every token owner.
 */
export async function stateOf(
  redis: Redis,
  prefix: string
): Promise<Map<string, string>> {
  const state = new Map<string, string>();
  let cursor = '0';
  do {
    const [next, keys] = await redis.scan(
      cursor,
      'MATCH',
      `${prefix}:*`,
      'COUNT',
      1000
    );
    cursor = next;
    for (const key of keys) {
      const dumped = (await redis.callBuffer('DUMP', key)) as Buffer | null;
      if (dumped) state.set(key, dumped.toString('hex'));
    }
  } while (cursor !== '0');
  return state;
}

/** Runs `refused`, which must reject with `errorName`, and checks it wrote nothing. */
export async function expectRefusal(
  world: RedisWorld,
  redis: Redis,
  refused: () => Promise<unknown>,
  errorName: string,
  match: Record<string, unknown> = {}
): Promise<Error> {
  const before = await stateOf(redis, prefixOf(world));
  const error = await refused().then(
    () => undefined,
    (e: unknown) => e as Error
  );
  expect(error, `expected ${errorName}`).toBeInstanceOf(Error);
  expect(error?.name).toBe(errorName);
  expect(error).toMatchObject(match);
  expect(await stateOf(redis, prefixOf(world))).toEqual(before);
  return error as Error;
}

const prefixes = new WeakMap<RedisWorld, string>();

/** A test World under its own key prefix, which `expectRefusal` snapshots. */
export function storageTestWorld(label: string): RedisWorld {
  const prefix = uniquePrefix(label);
  const world = createTestWorld({ keyPrefix: prefix });
  prefixes.set(world, prefix);
  return world;
}

export function keyPrefixOf(world: RedisWorld): string {
  return prefixOf(world);
}

function prefixOf(world: RedisWorld): string {
  const prefix = prefixes.get(world);
  if (!prefix) throw new Error('World created without withPrefix()');
  return prefix;
}

export interface RunOptions {
  specVersion?: number;
  /** Write run_started too (in-band on a spec 9+ run). */
  started?: boolean;
  input?: Uint8Array;
  executionContext?: Record<string, unknown>;
  workflowName?: string;
}

/** Creates a run, and starts it unless `started: false`. */
export async function createRun(
  world: RedisWorld,
  options: RunOptions = {}
): Promise<string> {
  const create = createOf(world);
  const specVersion = options.specVersion ?? SPEC_VERSION_SINGLE_ORCHESTRATOR;
  const runId = newRunId();
  await create(
    runId,
    event('run_created', {
      specVersion,
      eventData: {
        deploymentId: 'dpl_test',
        workflowName: options.workflowName ?? 'wf',
        input: options.input ?? new Uint8Array([1]),
        ...(options.executionContext && {
          executionContext: options.executionContext,
        }),
      },
    })
  );
  if (options.started !== false) {
    await create(
      runId,
      event('run_started', { specVersion }),
      specVersion >= SPEC_VERSION_SINGLE_ORCHESTRATOR
        ? { inBand: true, expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION }
        : undefined
    );
  }
  return runId;
}

/** The run's log as slots and types, with the list snapshot. */
export async function logOf(world: RedisWorld, runId: string) {
  const page = await world.events.list({ runId });
  return {
    snapshot: page.snapshot,
    slots: page.data.map((e) => eventIdToSlot(e.eventId)),
    types: page.data.map((e) => e.eventType),
    events: page.data,
  };
}

/** A promise and the function that settles it: a start signal for races. */
export function startSignal(): { ready: Promise<void>; go: () => void } {
  let go!: () => void;
  const ready = new Promise<void>((resolve) => {
    go = resolve;
  });
  return { ready, go };
}
