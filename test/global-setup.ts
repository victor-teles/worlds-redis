import {
  RedisContainer,
  type StartedRedisContainer,
} from '@testcontainers/redis';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    redisUrl: string;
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
  project.provide('redisUrl', url);
  return async () => {
    await container?.stop();
  };
}
