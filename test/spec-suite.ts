import { createTestSuite } from '@workflow/world-testing';
import {
  createFetcher,
  startServer,
} from '@workflow/world-testing/dist/src/util.mjs';
import { afterAll, beforeAll, expect, test, vi } from 'vitest';
import { uniquePrefix } from './helpers.js';

/**
 * Runs the shared `@workflow/world-testing` suite against the built World at
 * one spec version (`undefined`: the World's default, with
 * `WORKFLOW_SPEC_VERSION` unset). First checks that a run started through the
 * suite's own server is stamped with `expectedSpecVersion`, so a lane can
 * never silently test another version.
 *
 * Each file gets its own key prefix: the suite's server child processes
 * inherit it, and concurrent files must not consume each other's messages.
 */
export function specSuite(
  specVersion: number | undefined,
  expectedSpecVersion: number
): void {
  const previous = {
    spec: process.env.WORKFLOW_SPEC_VERSION,
    prefix: process.env.WORKFLOW_REDIS_KEY_PREFIX,
  };
  if (specVersion === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
  else process.env.WORKFLOW_SPEC_VERSION = String(specVersion);
  process.env.WORKFLOW_REDIS_KEY_PREFIX = uniquePrefix(
    `spec${specVersion ?? 'default'}`
  );

  beforeAll(() => {
    if (specVersion === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
    else process.env.WORKFLOW_SPEC_VERSION = String(specVersion);
  });

  afterAll(() => {
    if (previous.spec === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
    else process.env.WORKFLOW_SPEC_VERSION = previous.spec;
    if (previous.prefix === undefined) {
      delete process.env.WORKFLOW_REDIS_KEY_PREFIX;
    } else process.env.WORKFLOW_REDIS_KEY_PREFIX = previous.prefix;
  });

  test(`stamps and completes a spec ${expectedSpecVersion} run`, {
    timeout: 60_000,
  }, async () => {
    const server = await startServer({ world: './dist/index.js' }).then(
      createFetcher
    );
    const result = await server.invoke(
      'workflows/addition.ts',
      'addition',
      [1, 2]
    );
    const run = await vi.waitFor(
      async () => {
        const run = await server.getRun(result.runId);
        expect(run.status).toBe('completed');
        return run;
      },
      { timeout: 30_000, interval: 200 }
    );
    expect(run.specVersion).toBe(expectedSpecVersion);
  });

  createTestSuite('./dist/index.js');
}
