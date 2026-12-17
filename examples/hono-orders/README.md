# Order fulfillment with Hono and Redis

A small [Hono](https://hono.dev) API on [Nitro](https://v3.nitro.build) whose
order workflow runs on `better-world-redis`. One Redis holds the runs, the
queue, the hooks, the rate limit and the progress streams.

Each order runs as one durable workflow
([`workflows/fulfill-order.ts`](workflows/fulfill-order.ts)):

1. **Reserve stock.** This step fails for good (`FatalError`) when more than
   10 items are ordered. The run then fails, and its stream ends with a
   `failed` record.
2. **Wait for approval.** A hook waits up to 2 minutes for a reviewer. While
   it waits, the run takes no process, only a few keys in Redis.
3. **Charge.** `experimental_rateLimit()` allows at most 2 charges per second
   across every run and every server that shares the Redis. The step fails
   30% of the time and is retried.
4. **Wait 10 seconds** for the warehouse.
5. **Ship.**

Each stage appends a record to the run's stream. The API replays the records
and then follows the run live. The workflow closes the stream when it ends,
whatever the outcome, so a reader is never left waiting.

## Run it

Requirements: Node.js 22.13 or later, pnpm, and Docker (or any Redis 7 or
later on `localhost:6379`).

```bash
pnpm install
pnpm redis   # redis:7-alpine with AOF on, port 6379
pnpm dev     # http://localhost:3000
```

Start an order:

```bash
curl -s -X POST localhost:3000/orders \
  -H 'content-type: application/json' \
  -d '{"email":"ada@example.com","item":"keyboard","quantity":2}'
# {"orderId":"ord_…","runId":"wrun_…"}
```

Follow its progress in a second terminal. The request stays open until the
workflow finishes:

```bash
curl -N localhost:3000/runs/<runId>/progress
```

Approve it, or send `"approved": false` to reject it:

```bash
curl -s -X POST localhost:3000/orders/<orderId>/approval \
  -H 'content-type: application/json' \
  -d '{"approved":true,"reviewer":"sam"}'
```

About 10 seconds later the order ships. Read the result:

```bash
curl -s localhost:3000/runs/<runId>
# {"runId":"wrun_…","status":"completed","result":{"status":"shipped",…}}
```

## Things to try

- **Stop the server during the wait.** Approve an order, stop `pnpm dev`
  within 10 seconds, wait, then start it again. When the server starts,
  `world.start()` runs a recovery sweep, and the order ships without a new
  request.
- **Run two servers.** Start a second one with `PORT=3001 pnpm dev`. Both
  servers take work from the same Redis queue. Start orders on one server
  and approve them on the other.
- **Exceed the rate limit.** Approve six orders at once. Their `charged`
  records are about 500 ms apart.
- **Let an approval expire.** Leave an order alone for 2 minutes. It ends
  with `"status":"expired"` and its stock is released.
- **Inspect the runs** with the Workflow CLI: `pnpm inspect` for a table,
  `pnpm web` for the web UI. Both read from the same Redis.

## How the World is wired

[`plugins/start-world.ts`](plugins/start-world.ts) is the only Redis-specific
code:

```ts
import { createWorld } from 'better-world-redis';
import { setWorld } from 'workflow/runtime';

const world = createWorld();
setWorld(world);
// …and in the Nitro plugin: await world.start();
```

`setWorld()` makes the build include the World, so the server needs no
`WORKFLOW_TARGET_WORLD`. The Workflow CLI is a separate process, so the
`inspect` and `web` scripts set `WORKFLOW_TARGET_WORLD=better-world-redis`
for it.

`world.start()` is optional, because queue consumers start in the first
process that enqueues a message. Calling it at boot also runs the recovery
sweep, which wakes runs that were waiting when the server stopped.

## Configuration

The World reads its settings from the environment. Copy `.env.example` to
`.env` to change them:

| Variable                  | Default                  | Purpose                                                         |
| ------------------------- | ------------------------ | --------------------------------------------------------------- |
| `WORKFLOW_REDIS_URL`      | `redis://localhost:6379` | The Redis to use (`rediss://` for TLS)                          |
| `PORT`                    | `3000`                   | The port the server listens on. The queue delivers to this port |
| `WORKFLOW_LOCAL_BASE_URL` | —                        | Where the queue delivers, if not `http://localhost:$PORT`       |

The queue sends each run to the app's flow route over HTTP. If neither
`PORT` nor `WORKFLOW_LOCAL_BASE_URL` is set, the World cannot deliver, and
runs stay pending. The `dev` and `start` scripts set `PORT` to 3000 when it
is not set.

For every option (key prefix, concurrency, deployments, encryption,
diagnostics), see the
[configuration reference](../../docs/reference.md#configuration).

## Production build

```bash
pnpm build
pnpm start   # node .output/server/index.mjs on $PORT (default 3000)
```

`.output/` contains the server and the World. Copy it to the target host and
give it `WORKFLOW_REDIS_URL`. For a production Redis (persistence, failover,
no Redis Cluster), read
[Operational requirements](../../docs/operations.md#operational-requirements).

## Notes

- `resumeHook()` does not check who calls it. The approval route accepts any
  request; a real app checks the reviewer before calling it.
- Nitro is pinned to `3.0.260610-beta`, the version the Workflow SDK's own
  Hono workbench uses.
