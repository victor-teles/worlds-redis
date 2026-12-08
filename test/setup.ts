import { inject } from 'vitest';

// Child processes (the `@workflow/world-testing` server) read the URL from
// the environment, like a deployed app would.
process.env.WORKFLOW_REDIS_URL = inject('redisUrl');
