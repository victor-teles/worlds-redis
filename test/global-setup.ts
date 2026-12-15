import {
  RedisContainer,
  type StartedRedisContainer,
} from '@testcontainers/redis';
import { Redis } from 'ioredis';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    redisUrl: string;
  }
}

/**
 * The server's `redis_version`, which must start with
 * `WORKFLOW_REDIS_EXPECT_VERSION` when that is set (CI's matrix line, such
 * as `7.0.15`), so a leg never passes against the wrong Redis.
 */
async function checkVersion(url: string): Promise<void> {
  const client = new Redis(url, { lazyConnect: true, maxRetriesPerRequest: 1 });
  try {
    await client.connect();
    const info = await client.info('server');
    const version = /^redis_version:(\S+)/m.exec(info)?.[1] ?? 'unknown';
    const expected = process.env.WORKFLOW_REDIS_EXPECT_VERSION?.trim();
    if (
      expected &&
      version !== expected &&
      !version.startsWith(`${expected}.`)
    ) {
      throw new Error(
        `Redis ${version} does not match WORKFLOW_REDIS_EXPECT_VERSION=${expected}`
      );
    }
    console.log(`Tests run against Redis ${version}`);
  } finally {
    client.disconnect();
  }
}

/**
 * One Redis for the whole run: `WORKFLOW_REDIS_URL` when set (CI service,
 * a local server), otherwise a disposable `redis:7-alpine` container, the
 * oldest Redis this World supports. Test files isolate themselves with a
 * unique key prefix each.
 */
export default async function setup(project: TestProject) {
  const configured = process.env.WORKFLOW_REDIS_URL;
  let container: StartedRedisContainer | undefined;
  let url = configured;
  if (!url) {
    container = await new RedisContainer('redis:7-alpine').start();
    url = container.getConnectionUrl();
  }
  try {
    await checkVersion(url);
  } catch (error) {
    await container?.stop();
    throw error;
  }
  project.provide('redisUrl', url);
  return async () => {
    await container?.stop();
  };
}
