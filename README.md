# better-world-redis

A Redis [World](https://useworkflow.dev/docs/worlds) for the Workflow SDK v5:
storage, queue and streams in one Redis. It creates spec 10 runs by default,
the same as the first-party Worlds: the single-orchestrator protocol
(spec 9) with its in-band fence, plus `experimental_rateLimit()`. Spec 9 and
spec 8 runs stay available through `WORKFLOW_SPEC_VERSION`.

Tested against the Workflow SDK's own end-to-end suite (see
[End-to-end suite](#end-to-end-suite)).

## Install

```bash
pnpm add better-world-redis
```

Requires Node.js >= 22.13, the Workflow SDK v5 (`workflow` 5.9 or later), and
Redis >= 7.0 on a single primary (see
[Operational requirements](#operational-requirements)).

Select the World with an environment variable, in the app and in every
process that uses the Workflow CLI or `start()`:

```bash
WORKFLOW_TARGET_WORLD=better-world-redis
WORKFLOW_REDIS_URL=redis://localhost:6379
```

Or construct it yourself:

```ts
import { createWorld } from 'better-world-redis';

const world = createWorld({ url: 'redis://localhost:6379' });
await world.start(); // optional: start the queue consumers now
```

The package has a named `createWorld` export (the Workflow CLI needs it) and
the same function as its default export. Queue consumers start lazily, in
whichever process first enqueues a message, so an app that never calls
`start()` still processes its runs. `start()` also re-wakes the runs that
were active when the process last stopped.

A local Redis for development:

```bash
docker compose up -d   # redis:7-alpine with AOF on, port 6379
```

## Configuration

Options passed to `createWorld()` win over the environment, which wins over
the defaults.

| Environment variable                   | Option                | Default                  | Purpose                                                                            |
| -------------------------------------- | --------------------- | ------------------------ | ---------------------------------------------------------------------------------- |
| `WORKFLOW_REDIS_URL`, then `REDIS_URL` | `url`                 | `redis://localhost:6379` | Connection URL (`rediss://` for TLS)                                               |
| —                                      | `redis`               | —                        | A caller-owned `ioredis` client. See [connection policy](#lost-redis-replies)      |
| `WORKFLOW_REDIS_KEY_PREFIX`            | `keyPrefix`           | `workflow`               | Namespace of every key. Two Worlds with different prefixes share nothing           |
| `WORKFLOW_REDIS_WORKER_CONCURRENCY`    | `workerConcurrency`   | `50`                     | Queue deliveries in flight per process                                             |
| `WORKFLOW_REDIS_POLL_INTERVAL_MS`      | `pollIntervalMs`      | `500`                    | Fallback poll for due messages (pub/sub wakes consumers first)                     |
| `WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS` | `visibilityTimeoutMs` | `30000`                  | Delivery lease; renewed every third of it while a delivery runs                    |
| `WORKFLOW_REDIS_SKIP_WORKERS`          | `skipWorkers`         | off                      | `1`: this process never consumes queue messages                                    |
| `WORKFLOW_REDIS_DEPLOYMENT_ID`         | `deploymentId`        | `redis`                  | What `getDeploymentId()` returns                                                   |
| `WORKFLOW_LOCAL_BASE_URL`, `PORT`      | —                     | —                        | Where the queue delivers: `WORKFLOW_LOCAL_BASE_URL`, else `http://localhost:$PORT` |
| `WORKFLOW_SPEC_VERSION`                | —                     | `10`                     | `9` or `8` to create runs at that spec version                                     |
| `WORKFLOW_QUEUE_NAMESPACE`             | —                     | —                        | Read through `@workflow/world`, as the first-party Worlds do                       |

## Capabilities

| Capability            | What it means here                                                                                                                                                |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `inBandFence`         | Orchestrator writes are fenced on the run's `seqInBand`; a superseded orchestrator is refused before anything is written (spec 9)                                 |
| `rateLimits`          | `experimental_rateLimit()`: GCRA rate slots decided inside the same Lua script that commits the event (spec 10). `rateEventsInBatch` is not declared              |
| `maxConcurrency`      | The queue delivers a spec 9+ run's orchestrator messages one at a time, across every process (a per-run gate in Redis); wakes that arrive meanwhile are coalesced |
| `hookRetention`       | `tokenRetentionUntil` keeps a hook token reserved after its run ends (up to 30 days)                                                                              |
| `atomicStartHook`     | `start({ hook })` creates the run and its hook in one atomic operation                                                                                            |
| `hookResumeDedup`     | A repeated `resumeHook()` with the same `resumeId` returns the committed event; different contents are refused with 422                                           |
| `hookForceClaim`      | `hook_created` with `force` takes a token over from another run, recording it on both runs' logs                                                                  |
| `dynamicWorkflowCode` | Dynamic workflows: the run's workflow code is stored with the run and returned by `runs.get`                                                                      |

`queueAuthMode` is `'loopback'`: every delivery carries a queue auth key that
the World keeps in Redis (`<prefix>:queue-auth-key`), so the flow route
refuses requests that do not come from a World sharing that Redis and prefix.

Not implemented: `events.createBatch`, `queueBatch`, `invoke`,
`experimental_hold`, `events.subscribe`, `cancelMany`, `deleteDataMany`,
zero-retention purge, analytics, run encryption keys, deployment affinity.

## Operational requirements

- **One primary.** Standalone Redis, Sentinel, or a managed non-cluster
  endpoint. Redis Cluster is not supported: one Lua script updates per-run
  keys together with cross-run keys (hook tokens, run indexes, the queue).
- **Persistence.** Turn on AOF (`appendonly yes`; `appendfsync everysec` or
  `always`). A Redis without persistence loses every run, queued message and
  hook on restart. A restart without AOF also forgets every rate key's state,
  which briefly lets a key run faster than its limit.
- **Replication is asynchronous.** On failover a replica can lack the most
  recent acknowledged writes: a run's log can end up shorter than a worker
  believes (the in-band fence then refuses that worker's next write, and the
  run reloads), and a just-reserved rate slot can be lost (capacity is lost,
  never over-admitted).
- **Keep the flow route private.** Queue auth refuses forged deliveries, but
  the app's `/.well-known/workflow/v1/flow` route should still not be exposed
  more widely than it needs to be. Every process that runs workflows must
  reach the same Redis with the same key prefix, or its deliveries are
  refused as unauthenticated.
- **Synchronised clocks.** Storage decisions (hook retention, start-hook
  admission, rate slots) use the calling process's clock, as the first-party
  Worlds do. Run NTP on every host. Skew between hosts moves a rate slot by
  the skew; it cannot put two calls in one slot.
- **A rate key is shared** by every run of every app that uses the same Redis
  and key prefix. Use a different `WORKFLOW_REDIS_KEY_PREFIX` to keep two
  environments' limits apart.
- **Memory.** Runs, events and streams stay in Redis until deleted. Size the
  instance for the retained history and set `maxmemory-policy noeviction`:
  an evicted key is lost data.

### Lost Redis replies

A dropped connection can hide a successful write. The World disables
automatic replay on its command connection. An injected client with
`autoResendUnfulfilledCommands: false` and no `reconnectOnError` callback
can be used directly. Otherwise the World owns a duplicate with the same
connection settings and selected database. A callback requesting reconnect
and resend only triggers reconnection on that duplicate. If offline queuing
is disabled, the private command connection buffers calls only during its
first handshake. The original client keeps its settings and remains open
after `world.close()`.

- **Queue sends and stream writes.** One enqueue or physical stream batch
  (including close) gets a unique operation ID. Redis records its argument
  digest and result in the same script as the write. After a lost reply,
  the World tries once more with the same ID. A matching receipt returns
  the original result even if a worker already acknowledged the message.
  A new API call gets a new ID. The SDK's live step key still deduplicates
  sends only while its original message exists.
- **Other writes.** A lost claim never starts a handler. An unsettled
  delivery becomes eligible again when its lease expires. The World does
  not replay settlements, event writes (including steps, hooks and rate
  decisions), or snapshot saves and deletes after a disconnect. An explicit
  Redis `NOSCRIPT` still allows loading and running the missing script.
- **Unknown outcomes.** If the result cannot be established, these writes
  report `WorkflowWorldError` with code `REDIS_WRITE_OUTCOME_UNKNOWN`.
  Each attempt waits up to 10 seconds. A timeout does not cancel a command
  already in transit. Inspect durable state before retrying. Reuse a hook's
  `resumeId` for the same input, and use application idempotency keys
  for irreversible effects. Queue delivery remains at least once.

Receipt IDs carry a 30-second deadline. Redis refuses a first execution
past that deadline or more than 35 seconds before it. Keep application and
Redis clocks synchronized. Receipts expire 5 seconds after the deadline.
Budget roughly 35 seconds of peak enqueue and stream batch volume under
`<prefix>:receipt:*`. Local Redis 7.0 and 8.2 samples used 208–240 bytes
per key with a 42-character prefix (`MEMORY USAGE`). Measure your own
prefixes and allow for expiry overhead, replication and persistence.

Upgrade all producers and workers. Older clients can still replay pending
writes. No existing queued data needs migration. These protections depend
on Redis retaining the receipt and its corresponding write together.

## Performance

Where the time goes, measured with `pnpm bench` (the `@workflow/world-testing`
server running real workflows) and micro-benchmarks, on one laptop with
`redis:7-alpine` in Docker:

- **Round-trips.** A one-step run costs 8 Redis round-trips in total: 5
  `events.create` scripts plus enqueue, claim and ack. Each further step
  costs about 2 (one script per event, one atomic script each).
- **Redis time.** One `events.create` costs about 40 µs of Redis CPU, and one
  Redis core handles about 20k of them per second. In the end-to-end
  benchmark Redis stayed under 25% CPU at about 200 runs/s from 4 app
  processes. The app processes running the workflow code are the
  bottleneck, not the World.
- **Latency.** An unloaded one-step run completes in about 33 ms, compared
  with 28 ms on the Local World, which needs no network.
- **Queue.** Wakes go out over pub/sub, and a full process ignores them. A
  delayed message (a sleep or a retry) wakes consumers at its due time
  instead of waiting for the poll.
- **Streams.** Writes queued behind an in-flight append go out in one
  script call, and each stream has its own wake channel.

Settings that matter:

- **Auto-pipelining.** The connection the World creates turns on ioredis
  `enableAutoPipelining`, which gave about 30% more script calls per second
  and about 40% less Redis CPU per call at high concurrency. A connection
  passed in as `redis` keeps its own settings, so turn it on there too.
- **Latency to Redis.** Every step pays about 2 round-trips, so keep Redis in
  the same region or zone as the app.
- **`workerConcurrency`.** This bounds how many deliveries one process runs
  at once (50 by default). Scale out with more processes; any process can
  deliver any message.

```bash
pnpm bench                                   # 200 runs per scenario, Redis vs Local
BENCH_PROCESSES=4 BENCH_WORLDS=redis pnpm bench
```

## Development

```bash
pnpm install
pnpm lint
pnpm typecheck
pnpm build
pnpm test        # unit + upstream conformance suites
```

`pnpm test` uses `WORKFLOW_REDIS_URL` when set, otherwise it starts a
disposable `redis:7-alpine` container with Testcontainers (Docker required).
Each test file uses a key prefix of its own. It runs upstream's
`inBandFenceConformance`, `atomicStartHookConformance` and the
`@workflow/world-testing` suite at spec 8, 9 and 10.

## End-to-end suite

`pnpm e2e` runs the Workflow SDK's own end-to-end suite
(`packages/core/e2e` in [vercel/workflow](https://github.com/vercel/workflow),
at the commit pinned in `scripts/e2e-upstream.mjs`) against this World, the way
upstream runs it against its Postgres World:

```bash
pnpm e2e -- --app nextjs-turbopack --vm node                # prod lane, spec 10
pnpm e2e -- --app nextjs-turbopack --vm quickjs
pnpm e2e -- --app nextjs-turbopack --vm node --lane spec9   # spec 9 runs
pnpm e2e -- --app nextjs-turbopack --vm node --lane spec8   # spec 8 runs
pnpm e2e -- --app nextjs-turbopack --vm node --lane dev     # `pnpm dev` server
pnpm e2e -- --app hono --vm node
pnpm e2e -- --app nextjs-turbopack -t 'sleeping'            # some tests only
pnpm e2e -- --help
```

What it does:

1. Clones upstream into `.e2e/upstream` at the pinned commit, installs it with
   its own pnpm and builds its packages, once per commit (stamp:
   `.e2e/upstream-stamp.json`). Upstream needs Node.js >= its
   `.node-version`; when the current Node.js is older, the script downloads
   that version into `.e2e/node/` (checksum verified) and uses it for the run.
   The first run takes a while (the SWC plugin is built from Rust, so `cargo`
   must be installed).
2. Builds and packs this package, installs the tarball into a temporary
   directory outside the repository, and points `WORKFLOW_TARGET_WORLD` at it
   by absolute path.
3. Starts a disposable `redis:7-alpine` container on a free port (or a local
   `redis-server` when Docker is missing). With `--redis-url` (or
   `WORKFLOW_REDIS_URL`) it reuses that Redis under a key prefix of its own,
   flushed before and after.
4. Builds the workbench app with upstream's `local-build.test.ts`, starts it
   (`pnpm start`, or `pnpm dev` in the dev lane) with dynamic workflows on,
   waits for its manifest, and runs `pnpm run test:e2e` with
   `WORKFLOW_E2E_EXPECT_START_HOOK=1` and
   `WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS=1`. `WORKFLOW_PUBLIC_MANIFEST=1`,
   the Redis URL and the lane's `WORKFLOW_SPEC_VERSION` reach the build, the
   app and the runner alike. Queue auth stays on.
5. Always stops the app server and Redis, also on Ctrl-C.

Logs and vitest JSON reports go to `.e2e/logs/<run>/` (`setup.log`,
`app-build.log`, `app-server.log`, `runner.log`, `summary.txt`). The script
exits non-zero when any test fails.

| Lane             | App server                      | Runner                          |
| ---------------- | ------------------------------- | ------------------------------- |
| `prod` (default) | built app, `pnpm start`         | `test:e2e` (runs are spec 10)   |
| `spec9`          | same, `WORKFLOW_SPEC_VERSION=9` | same, `WORKFLOW_SPEC_VERSION=9` |
| `spec8`          | same, `WORKFLOW_SPEC_VERSION=8` | same, `WORKFLOW_SPEC_VERSION=8` |
| `dev`            | `pnpm dev`                      | `dev.test.ts`, then `test:e2e`  |

CI (`.github/workflows/e2e.yml`) runs the `prod` lane over upstream's app
matrix x `node`/`quickjs` on every pull request, plus the other lanes on
nextjs-turbopack, and every lane over every app nightly.

### Queue auth in e2e

Upstream runs its Local World e2e lanes with `WORKFLOW_QUEUE_AUTH=off`,
because the test runner there cannot always present the app's key. This
World keeps the key in Redis, so the runner, the CLI and the app all share it
and the suite runs with queue auth on. `--queue-auth-split` reproduces
upstream's split (the suite with auth off and dynamic workflows off, then
`e2e-dynamic-workflow.test.ts` alone with auth on) should a test ever need it;
no test needs it at the pinned commit.

## Draft `worlds-manifest.json` entry

For upstream's [`worlds-manifest.json`](https://github.com/vercel/workflow/blob/main/worlds-manifest.json)
(not submitted):

```json
{
  "id": "better-world-redis",
  "type": "community",
  "package": "better-world-redis",
  "name": "Redis (spec 10)",
  "description": "Redis World with the in-band fence and rate limits (spec 10), Lua-scripted atomic event log, durable leased queue with per-run gating, and Redis-backed streams.",
  "repository": "https://github.com/<owner>/better-world-redis",
  "docs": "https://github.com/<owner>/better-world-redis#readme",
  "features": [],
  "env": {
    "WORKFLOW_TARGET_WORLD": "better-world-redis",
    "WORKFLOW_REDIS_URL": "redis://localhost:6379"
  },
  "services": [
    {
      "name": "redis",
      "image": "redis:7-alpine",
      "ports": ["6379:6379"],
      "healthCheck": {
        "cmd": "redis-cli ping",
        "interval": "10s",
        "timeout": "5s",
        "retries": 5
      }
    }
  ]
}
```

## License

Apache-2.0. See [LICENSE](LICENSE).
