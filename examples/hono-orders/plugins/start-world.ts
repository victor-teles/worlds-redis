import { createWorld } from 'better-world-redis';
import { definePlugin } from 'nitro';
import { setWorld } from 'workflow/runtime';

// Use the Redis World for every `start()`, `getRun()`, `resumeHook()` and
// queue delivery in this server. Constructing it here (instead of naming it
// in WORKFLOW_TARGET_WORLD) bundles it into the build output. It reads
// WORKFLOW_REDIS_URL and the other WORKFLOW_REDIS_* variables; options passed
// to createWorld() win over them.
const world = createWorld();
setWorld(world);

export default definePlugin(async () => {
  // Queue consumers would otherwise start lazily, in the first process that
  // enqueues something. Starting them at boot also runs one recovery sweep,
  // so runs that were sleeping or waiting when the server stopped carry on
  // without a new request.
  await world.start();
  console.log('[orders] Redis World started');
});
