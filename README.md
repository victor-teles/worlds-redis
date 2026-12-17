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
`start()` still processes its runs. `start()` also runs one
[recovery sweep](#recovery-of-lost-wakes): it wakes the active runs whose
last recorded work no queued wake covers.

A local Redis for development:

```bash
docker compose up -d   # redis:7-alpine with AOF on, port 6379
```

A complete app is in [`examples/hono-orders`](examples/hono-orders): a Hono
API on Nitro with an order workflow that uses steps, `sleep()`, an approval
hook, `experimental_rateLimit()` and a progress stream, all on this World.

## Configuration

Options passed to `createWorld()` win over the environment, which wins over
the defaults.

| Environment variable                        | Option                        | Default                  | Purpose                                                                                                   |
| ------------------------------------------- | ----------------------------- | ------------------------ | --------------------------------------------------------------------------------------------------------- |
| `WORKFLOW_REDIS_URL`, then `REDIS_URL`      | `url`                         | `redis://localhost:6379` | Connection URL (`rediss://` for TLS)                                                                      |
| —                                           | `redis`                       | —                        | A caller-owned `ioredis` client. See [connection policy](#lost-redis-replies)                             |
| `WORKFLOW_REDIS_KEY_PREFIX`                 | `keyPrefix`                   | `workflow`               | Namespace of every key. Two Worlds with different prefixes share nothing                                  |
| `WORKFLOW_REDIS_WORKER_CONCURRENCY`         | `workerConcurrency`           | `50`                     | Queue deliveries in flight per process                                                                    |
| `WORKFLOW_REDIS_POLL_INTERVAL_MS`           | `pollIntervalMs`              | `500`                    | Fallback poll for due messages (pub/sub wakes consumers first)                                            |
| `WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS`      | `visibilityTimeoutMs`         | `30000`                  | Delivery lease; renewed every third of it while a delivery runs                                           |
| `WORKFLOW_REDIS_DELIVERY_TIMEOUT_MS`        | `deliveryTimeoutMs`           | `0` (none)               | Longest wait for one delivery's answer. See [delivery failures](#delivery-failures-and-parked-messages)   |
| `WORKFLOW_REDIS_DRAIN_TIMEOUT_MS`           | `drainTimeoutMs`              | `0` (cancel at once)     | How long `close()` lets active deliveries finish. See [shutdown](#shutdown-draining-and-lost-leases)      |
| `WORKFLOW_REDIS_SKIP_WORKERS`               | `skipWorkers`                 | off                      | `1`: this process never consumes queue messages                                                           |
| `WORKFLOW_REDIS_DEPLOYMENT_ID`              | `deploymentId`                | `redis`                  | What `getDeploymentId()` returns. Recorded on each run and queued message                                 |
| `WORKFLOW_REDIS_DEPLOYMENT_ROUTING`         | `deploymentRouting`           | `shared`                 | `strict`: workers claim only their own deployment's messages. See [deployments](#deployments)             |
| `WORKFLOW_REDIS_RECOVERY_INTERVAL_MS`       | `recoveryIntervalMs`          | `60000`                  | Period of the background recovery sweep; `0` turns it off. See [recovery](#recovery-of-lost-wakes)        |
| `WORKFLOW_REDIS_RECOVERY_GRACE_MS`          | `recoveryGraceMs`             | `15000`                  | How old uncovered work must be before a sweep wakes its run                                               |
| `WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS`   | `retention.deleteDataAfterMs` | off                      | Delete a finished run's payloads this long after it finished. See [deletion settings](#deletion-settings) |
| `WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS`       | `retention.deleteRunAfterMs`  | off                      | Delete a finished run whole this long after it finished. See [deletion settings](#deletion-settings)      |
| —                                           | `diagnostics`                 | off                      | Opt-in signal sink and health sampling. See [health and diagnostics](#health-and-diagnostics)             |
| `WORKFLOW_REDIS_ENCRYPTION_SCHEDULE`        | `encryption.schedule`         | off                      | Run encryption key schedule (JSON). See [run encryption](#run-encryption)                                 |
| `WORKFLOW_REDIS_ENCRYPTION_SCHEDULE_SHA256` | `encryption.scheduleSha256`   | —                        | The schedule's pinned digest                                                                              |
| `WORKFLOW_REDIS_ENCRYPTION_KEYS`            | `encryption.keys`             | —                        | Secret ring (JSON: version id → base64). Server-side secret store only                                    |
| `WORKFLOW_LOCAL_BASE_URL`, `PORT`           | —                             | —                        | Where the queue delivers: `WORKFLOW_LOCAL_BASE_URL`, else `http://localhost:$PORT`                        |
| `WORKFLOW_SPEC_VERSION`                     | —                             | `10`                     | `9` or `8` to create runs at that spec version                                                            |
| `WORKFLOW_QUEUE_NAMESPACE`                  | —                             | —                        | Read through `@workflow/world`, as the first-party Worlds do                                              |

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
| `deploymentAffinity`  | Declared only with `deploymentRouting: 'strict'`: each run's messages are claimed only by workers of the deployment that created it                               |

`events.createBatch` is implemented (the method's presence is its
capability). One batch is one Lua script call: the in-band fence is checked
once, before anything is written, and each item then runs the same handler
its single `events.create` runs, so a batched item stores exactly what its
single write stores (slots, entities, `occurredAt`, payload bytes,
retention). The answer has one result per item, in request order: a
committed item gets its event and entity, a refused one the status its
single write would have had (409, 410, 425; 404 for a step or wait not
found) and writes nothing, and
every later item for the same `correlationId` is refused too (409
`batch-earlier-item-failed`). The committed items take consecutive slots,
and an in-band batch reports `allocated` and the skipped-slot report like a
single write. A batch takes only step and wait events, at most 100 of them, with no
byte limit of its own (it stores the bytes its single writes would store);
anything else, a run below spec 6, and a repeated entity below spec 9 (except a
`step_created` followed by its `step_started`) are refused whole with 400.
A lost reply is never resent by the World. Rate events are never batched
(`rateEventsInBatch` is not declared).

`queueAuthMode` is `'loopback'`: every delivery carries a queue auth key that
the World keeps in Redis (`<prefix>:queue-auth-key`), so the flow route
refuses requests that do not come from a World sharing that Redis and prefix.

Redis-specific additions: `listParkedMessages()` and `redriveParkedMessage()`
([parked messages](#delivery-failures-and-parked-messages)),
`runMaintenance()` ([maintenance](#hook-retention-and-maintenance)), and a
third `{ responses }` argument to `registerHandler` and `registerRoute`.

Zero retention (`$retention: '0'`) and `runs.deleteDataMany` are
supported; see [data retention](#data-retention-and-pruning). The SDK has
no capability flag for them.

Run encryption keys (`getEncryptionKeyForRun`) are opt-in; see
[run encryption](#run-encryption).

Not implemented: `queueBatch`, `invoke`, `experimental_hold`,
`events.subscribe`, `cancelMany`, analytics. Without `queueBatch` the SDK
publishes a fan-out as concurrent `queue` calls, and without
`events.subscribe` a waiting orchestrator suspends and the queue wakes its
run; see [performance](#performance) for why both stay that way.

## Operational requirements

- **One primary.** Standalone Redis, Sentinel, or a managed non-cluster
  endpoint. Redis Cluster is not supported: one Lua script updates per-run
  keys together with cross-run keys (hook tokens, run indexes, the queue).
- **Persistence.** Turn on AOF (`appendonly yes`; `appendfsync everysec` or
  `always`). A Redis without persistence loses every run, queued message and
  hook on restart. A restart without AOF also forgets every rate key's state,
  which briefly lets a key run faster than its limit.
- **Replication is asynchronous, so failover can lose acknowledged
  writes.** A promoted replica can lack writes that the old primary
  acknowledged, even with `appendfsync always` on both and after `WAIT`.
  AOF protects a restart of the same instance, not the copy that replaces
  it. A restore from a backup also loses every write after the backup
  point. The lost history can include runs, events, queue messages and
  leases, hooks and their tokens, deduplication records and receipts,
  stream chunks, the queue auth key and rate reservations.
- **A lost rate reservation can admit an extra call.** In a local drill a
  stale replica, once promoted, admitted a second call under a
  one-per-minute key 10–17 ms after the first. The in-band fence only
  compares the history Redis still has: it refuses a worker whose log is now
  shorter, and the run replays, but it cannot bring back what was lost.
  Give each external effect a stable business key stored independently of
  Redis, such as merchant, order and charge number. Enforce strict
  external quotas at an authority that survives the same
  failure. See [Redis recovery](docs/redis-recovery.md) for the restart,
  restore and failover runbook and the drill
  (`node scripts/redis-recovery.mjs --scenario all`).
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
  an evicted key is lost data. [`health()`](#health-and-diagnostics)
  reports the policy, headroom and evictions.

### Queue polling and upgrades

Consumers start polling as soon as queue authentication succeeds. A failed
or pending pub/sub subscription leaves polling and lease renewal running.
The worker retries failed subscriptions with backoff and jitter. Registering
a handler wakes an active consumer. Set `skipWorkers: true` for a producer
that should never claim or recover messages.

With a reachable HTTP target, shared workers claim from the global sorted set
`<prefix>:q:due`. Otherwise they take turns among registered in-process
handlers using `<prefix>:q:due:<queuePrefix>`. With no target they only
recover expired leases. Each due message has a prefix index entry. A
routable deployment adds two more entries, one for the build and one
for the build and prefix together. Workers check the global score and
message state before delivery.

Older producers write only the global set. Restricted workers repair the
prefix and deployment indexes in the background using `ZSCAN` and a
shared cursor. The repair also routes each message by its run as stored
now (see [Deployments](#deployments)). Each Lua repair checks at most 200
entries. Large backlogs can take several
poll intervals to reach older messages. Repair repeats after each pass to
pick up writes during rolling upgrades. The global set stays current for
rollback. No blocking migration or manual backfill is required.

### Deployments

Every queued message records a deployment (`dep`). For a message of a
run, the run's stored `deploymentId` is authoritative and `dep` is only a
cache of it. A message sent before its run is stored records only the
deployment the message names (`runInput`, `runContext`, `hookInput` or
the send options). With no such name it records no deployment until the
run is stored, and never the sender's. A message without a run (a health
check, a custom message) records the deployment it names, else the
sender's. Workers also index each due message under
`<prefix>:q:dd:<deployment>`, so `ZCARD <prefix>:q:dd:<deployment>` shows
what one deployment has due or delayed right now. It does not count
suspended, leased, gated, pending or parked work.

A message is routed by its run again whenever a strict worker is about to
claim it, whenever it becomes due (a retry, a lapsed lease, a gate's
wake, a handoff, a redrive), and by the background
[repair](#queue-polling-and-upgrades), which reaches delayed messages too.
So a message sent before its run was stored under another deployment
moves to its run's deployment, and that deployment is woken, even when no
worker of the deployment it first named runs. Until its run is stored, a
message that names no deployment waits in the global index, visible to
`ZCARD <prefix>:q:due`, and no strict worker takes it.

**Shared routing (default).** Workers ignore deployment when claiming messages.
`deploymentAffinity` stays undeclared, because the default deployment ID
`redis` identifies no build.

**Strict routing.** With `deploymentRouting: 'strict'`, a worker claims
only messages recorded for its own `deploymentId`: wakes, steps, timers,
hook resumes and retries alike, over HTTP or in-process. The World then
declares `deploymentAffinity`, so the runtime sends a misrouted delivery
back to its run's deployment. Strict mode needs a `deploymentId` of 1–128
characters from `A–Z a–z 0–9 . _ -`, other than `redis` and `latest`;
`createWorld()` refuses anything else. A strict producer refuses, before
writing anything, a message that names an invalid deployment or two
different ones, or one that names a deployment other than its run's. A
refused message can leave an expiring [receipt](#lost-redis-replies).
Both run creation paths validate the pinned deployment before creating a
run. When a strict claim corrects an older routing hint, the worker drops
a conflicting step `runContext` so the SDK reads the stored run. It also
corrects the build on a stale start payload.

Strict HTTP workers serve the SDK workflow prefix for their
`WORKFLOW_QUEUE_NAMESPACE` plus explicitly registered routes and handlers.
Run a consumer for each required build and namespace. When a run records
a queue namespace, the World sends its workflow wakes there even when a
hook resume or forced claim comes from another namespace. The first
workflow wake for an older run recovers its `queuePrefix` from its stored
execution context before marking any work covered. For runs without
a recorded namespace, keep the same default namespace on every producer
and recovery worker.

To turn strict routing on:

1. Follow the [event writer upgrade](#hook-retention-and-maintenance)
   below. Upgrade every producer and worker in shared mode first, so new
   messages record `dep`. Strict workers index older messages in the
   background [repair](#queue-polling-and-upgrades), reading each one's
   deployment from its stored run, a bounded batch at a time. For an older
   queued start whose run is missing, repair can use a valid immutable
   deployment ID from `runInput`.
2. Stop every old worker that claims without restriction, then start the
   strict workers. Each deployment must keep at least one strict worker
   until its runs finish: no other deployment takes its messages.
3. Messages with no routable deployment (written under the old default
   `redis`, or for a run that no longer exists) are never mapped to a
   build automatically. Drain ambiguous work in the shared phase with
   matching code before introducing any incompatible builds on that prefix.

**Rolling back to shared routing.** A shared worker claims every
message on the key prefix, whatever build its run is pinned to. Never
start one, and never switch a strict worker to shared, on a key prefix
where any run pinned to another build is still active. An empty
`<prefix>:q:dd:<deployment>` does not prove that a build is drained. A
run that waits on a hook or a long sleep has no due message. Neither has
a run whose message is leased by a running delivery, gated behind another
delivery, coalesced into it as a pending wake, or parked. Its next wake
would then run on whatever build claims it. To roll back:

1. Stop starting runs on the builds you are leaving. Keep at least one
   strict worker of every pinned build running.
2. Wait until no run of those builds is active. List
   `runs.list({ status: ['pending', 'running'] })` and compare each run's
   `deploymentId`. Finish, cancel or let each one end. Resolve each
   parked message of those runs with `listParkedMessages()`: redrive it
   while its build still runs, or cancel its run.
3. Only then stop the strict workers and start shared workers, all
   running one replay-compatible build.

To serve an older build again without leaving strict routing, start
strict workers with that build's `deploymentId`. Its runs' messages are
still routed to it.

Run gates and target holds stay per queue prefix, shared across
deployments: one deployment's slow orchestrator can delay another
deployment's run of the same workflow on the same prefix, never deliver
it.

### Recovery of lost wakes

A producer can stop after it commits work and before it enqueues the wake
for it: a run created by `start()`, a step's outcome written by a
background handler, a hook resume, or a forced hook claim of another run.
Each of these writes raises the run's work generation in
`<prefix>:{<runId>}:orch`. Enqueuing an immediate orchestrator wake marks
that generation covered in the same Lua script. Writes by the in-band
orchestrator itself raise nothing, so a run waiting on a hook or a timer
has no uncovered work. Only an orchestrator wake counts as coverage: a
step message, a health check, a long wait's intermediate hop and an
`invoke` request carry a run ID but cover nothing.

An orchestrator delivery that commits `step_created` in band and dies
before sending the step needs no recovery wake. The SDK also arms the
earliest wait timer before committing `wait_created`. If it dies between
those operations, the timer remains scheduled and the creator can retry
with the same timer key. In both cases the creator's lease covers the run. The
message is redelivered after its lease lapses, as the same message with a
`deliveryCount` above 1. The runtime re-sends a step only on such a
redelivery, and arms a wait's timer only from the message that created
the wait (`creatorMessageId`). A fresh wake would do neither, so the
sweep adds none.

The recovery sweep reads the active runs (`pending` and `running`) in
pages of 100. Each sweep saves its cursor and upper run ID with a shared
lease in `<prefix>:q:recovery`. Newer IDs wait for the next pass, so
steady arrivals cannot keep extending a sweep. Concurrent processes share one sweep, and a
process that takes over a lapsed lease resumes from the cursor. For each
run whose work is uncovered and older than `recoveryGraceMs`, the sweep
enqueues one plain wake to the run's queue namespace and deployment. The
comparison is atomic with the write, so concurrent sweeps add at most one
wake per generation. Runs written before generations existed are woken
once. Finished runs drop their generations.

`start()` sweeps once, unless `skipWorkers` is set. A process whose
consumers are running also sweeps every `recoveryIntervalMs`, skipping the
sweep when another process finished one within that interval. Sweep
failures are logged, not thrown. Below spec 9 the orchestrator writes all
its events out of band, so a sweep can wake such a run once more after it
suspends; the replay finds no new work.

### Run gates and pending wakes

For spec 9 and later, a run gate serializes orchestrator deliveries within
each queue prefix. The gate keeps one pending message off the due indexes
until a rerun or handoff covers it. If the handler instead requests a delay
or fails, the wake becomes due immediately and the original message keeps
its retry deadline. A worker that stops or loses its lease leaves the gate
and pending wake with the original message for redelivery.

Messages that carry their own input wait in FIFO order. Each release
reserves one successor. When another message is waiting, the owner yields
after one successful rerun so fresh wakes cannot keep it ahead forever.
Without waiters the existing limit of 32 reruns per hold still applies.
Workers check up to 16 residual gate queues per claim, including after a
restart. The sorted set `<prefix>:q:drains` tracks unfinished transfers.

**Upgrade consumers together.** Stop the older workers before starting
the new ones. Queue-only producers can keep enqueuing. All event writers
must follow the [maintenance upgrade](#hook-retention-and-maintenance).
A new worker can recover a count-only gate left by an old worker using
only the run identity, spec version and any saved resume metadata.

Old workers cannot preserve the new pending messages. Before downgrading,
pause producers and let the new workers finish all gate transfers. Check that
`ZCARD <prefix>:q:drains` is zero and use `SCAN` with
`MATCH <prefix>:q:gate:*` to confirm no gate or waiting list remains
before switching consumers.

### Delivery failures and parked messages

A regular delivery expects exactly `{"ok":true}` or `{"timeoutSeconds":n}`.
The delay must fit a safe integer timestamp in milliseconds. A `null`
delay requests 900 seconds. An `invoke` message expects `{"result":...}`
or `{}` for an undefined result. The default strict policy rejects all
other 2xx answers, including HTML, empty, truncated or oversized (over
1 MiB) bodies and envelopes with extra fields. Such an
answer usually means that another server owns the port or that a proxy
answered. The handler may still have run, so the outcome is uncertain.

| Outcome                                 | Counted (`attempt`) | Budget                               | Reason code          |
| --------------------------------------- | ------------------- | ------------------------------------ | -------------------- |
| Handler failed (non-2xx, not a refusal) | yes                 | 256 attempts                         | `http_error`         |
| Invalid 2xx answer                      | yes                 | 256 attempts; pauses the target      | `malformed_response` |
| Connection broke after the request left | yes                 | 256 attempts                         | `transport`          |
| Answer body cut off                     | yes                 | 256 attempts                         | `interrupted`        |
| `deliveryTimeoutMs` passed              | yes                 | 256 attempts                         | `deadline`           |
| Spec 9+ handoff (0 seconds)             | no                  | 10,000 handoffs, then counted        | —                    |
| `{ timeoutSeconds }` reschedule         | yes                 | 256 attempts                         | `rescheduled`        |
| Refused, then the key in Redis changed  | no                  | 16 immediate retries per delivery    | —                    |
| Refused with an unchanged key           | no                  | 5 refusals; pauses the target        | `auth_refused`       |
| Never connected (refused, DNS, no URL)  | no                  | 64 failures                          | `unreachable`        |
| `close()` cancelled it (past any drain) | yes                 | released without a failure increment | —                    |

Retries use the existing backoff: 5 seconds for 32 failures, then doubling
to 1 minute. When a budget runs out, the message is **parked**, not deleted.
For a spec 9 or later step message (one with a `stepId`), the World parks
only after `QUEUE_MIN_STEP_REDELIVERY_SPAN_MS` (1 hour) since its first
delivery, because the runtime fails such a step only after that span.
Until then it keeps retrying for every reason, including refusals. The
counting rules above still apply. An exhausted step waits at least 1 minute
between them, even after a `{ timeoutSeconds: 0 }` answer. Every other
message, including spec 9 orchestrator messages, parks when a budget runs
out.

The answer deadline is off by default because one delivery runs inline steps
before it answers. When you set `deliveryTimeoutMs`, a delivery that runs
longer is cut off and retried as a counted failure. The handler may still
be running. The deadline applies while `close()` drains too. Both
`deliveryTimeoutMs` and `drainTimeoutMs` accept whole milliseconds from
0 through 2,147,483,647. Invalid values fail configuration.

**Paused targets.** A refusal with the key that Redis holds, or an invalid
2xx answer, pauses that queue prefix's target for every process. A pause
lasts 5 seconds, doubles up to 5 minutes, and is stored in
`<prefix>:q:hold:<queuePrefix>`. The key expires 10 minutes after the
pause ends. The prefix's messages stay due but wait. When the pause ends,
the first message that a claim actually takes probes the target. A message
held back by its run gate does not use the probe. The probe is tied to that
delivery's lease, and the heartbeat renews the pause with the lease, so a
slow probe stays the only delivery to the target for as long as it runs.
If the probe's lease is lost (process crash or `close()`), the next claim
takes a new probe. The other messages recheck every second. A valid answer,
or a non-2xx answer that is not a refusal, ends the pause, but only from a
delivery claimed after the pause began. A late answer from a delivery sent
before the pause cannot end it. Other prefixes keep running. A sanitized `queue target paused` error is
logged at most once a minute per prefix.

**What a parked message keeps.** A parked message keeps its ID, body,
caller headers, idempotency key, timings, counters, reason and generation.
It is never claimed or expired, and it does not hold a lease or a due-index
entry. The World never stores the queue auth key with a message. Parking
releases the run gate like a retry: a wake queued meanwhile is delivered.
The SDK step key stays owned by the parked message, even after 24 hours.
A resend of that step is deduplicated against the parked message. Each
parking logs `queue message parked` with the reason and the parked count.
Each worker start warns when parked messages exist. Logs and listings
never include response bodies, payloads, headers, URLs or the auth key.
They include only names, IDs, counts, error names and codes.

**Recovering parked messages.** Use the World object in trusted code,
such as a script or an admin job behind your own authorization. Do not
expose these methods to request input. No HTTP endpoint is provided.

```ts
const world = createWorld();
let cursor: string | undefined;
do {
  const page = await world.listParkedMessages({ cursor, limit: 100 });
  for (const parked of page.messages) {
    // messageId, queueName, runId, reason, lastError, generation,
    // attempts, failures, authRefusals, connectFailures, parkedAt, ...
  }
  cursor = page.nextCursor;
} while (cursor);

await world.redriveParkedMessage({ messageId, generation });
```

1. Fix the target. Use the same Redis and `WORKFLOW_REDIS_KEY_PREFIX` for
   `auth_refused`. Check the base URL and port owner for
   `malformed_response` and `unreachable`. Fix the failing step for
   `http_error`.
2. Verify uncertain effects. A message with `transport`, `interrupted`,
   `deadline` or `malformed_response` failures may have run its step.
   Inspect the run with `runId` and the external system before you redrive.
   A redrive can repeat an external effect, so use idempotency keys.
3. Redrive with the listed `generation`. Redrive is atomic and returns one
   status. The first call returns `redriven`. Repeats and concurrent calls
   for the same generation return `already-redriven` while the message
   still exists and has not been parked again. After acknowledgement the
   record is gone and the result is `not-found`. If a redrive returns
   `REDIS_WRITE_OUTCOME_UNKNOWN`, repeat it with the same generation.
   A `not-found` result cannot confirm whether the first redrive ran.
   Check the run and external effects before taking further action.
   A generation older than the current parking returns `stale`.
   The run check applies to every message of a
   run, including step messages, of any spec version. If the run is
   `completed`, `failed` or `cancelled`, or the run does not exist, the
   result is `ineligible`. A start message is the exception: its run may
   not exist yet. A message without a run is not checked. All of these
   checks run before any write. When another message holds the idempotency
   key, the result is `conflict`. Redrive keeps
   all counters and starts new budgets. It also restarts the minimum span
   and ends the target pause. The next delivery is counted above all earlier
   deliveries, so the runtime's delivery cap can fail a step whose
   log shows no progress.

A message for a run that has finished or no longer exists stays parked.
Listings show its `runId`. Nothing redrives or expires parked messages
automatically. Rows parked by the first version of this feature have no
recorded `runId`. Redrive reads their run from the body, and listings show
the run only for gated orchestrator messages.

**Upgrades and downgrades.** Queue-only producers from earlier versions
can keep sending. Upgrade [event writers](#hook-retention-and-maintenance)
together. Older workers drop exhausted messages
instead of parking them, and they acknowledge invalid 2xx answers. Upgrade
every consumer together. Before a downgrade, redrive or resolve all parked
messages, confirm that `ZCARD <prefix>:q:parked` is zero, and let paused
targets recover. Older versions never list, deliver or delete parked
messages, which would keep their idempotency keys forever. Registered
targets that intentionally answer with custom bodies must opt in with
`registerRoute(prefix, path, { responses: 'lenient' })` or
`registerHandler(prefix, handler, { responses: 'lenient' })`. The SDK's
flow route is always strict.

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
  not replay settlements, event writes (including steps, hooks, rate
  decisions and `events.createBatch`), or snapshot saves and deletes after
  a disconnect. An in-band write sent again by its orchestrator is refused
  by the fence if the first attempt committed. An explicit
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

### Shutdown, draining and lost leases

The library installs no signal handlers. Call `world.close()` from your
host's shutdown hook, for example on `SIGTERM`. Repeated and concurrent
calls share one shutdown.

1. `close()` first stops claiming, the recovery sweep and
   [maintenance](#hook-retention-and-maintenance), all at once. Polls,
   wakes, index repair and subscription retries stop. A claim that Redis
   answers afterwards is given back at once. A sweep sends no more wakes,
   even for a page it is still reading; the next sweep repeats that page.
   Maintenance starts no further page and resumes from Redis later.
2. With `drainTimeoutMs` (or `WORKFLOW_REDIS_DRAIN_TIMEOUT_MS`) above zero,
   active deliveries keep running for up to that long. Their leases are
   still renewed, and their answers settle as usual: acknowledged,
   retried, handed off or parked. Runs and streams stay usable meanwhile.
3. At the drain deadline, or at once with the default `0`, the worker
   aborts each remaining request and releases its message for redelivery.
   The cancelled delivery keeps its attempt and delivery counts. Both
   advance on the next claim. Cancellation does not increment the failure
   counter. A settle script already in flight can finish.
4. Releases, settles in flight, accepted stream writes and the World's own
   connections then share **one visibility timeout**. Whatever Redis has
   not answered by then is abandoned and its connection dropped. Those
   leases lapse and other workers redeliver the messages. A connection
   passed in as `redis` is never closed.

So `close()` returns within `drainTimeoutMs + visibilityTimeoutMs` plus
scheduling delay. Give the host at least that much termination grace
(Kubernetes `terminationGracePeriodSeconds`, for example) and route no new
HTTP deliveries to the instance once it starts closing. Set
`drainTimeoutMs` to the longest delivery you want a rolling restart to
finish. Setting it back to `0` restores immediate cancellation.

**Cancellation is cooperative.** Aborting a request does not stop a
handler that ignores its signal, nor any side effect it already started.
A handler that is still running when its message is redelivered can
overlap its successor. Make steps idempotent with application keys; queue
delivery is at least once.

**Lease ownership.** A worker treats a lease as lost when Redis reports
that another claim holds it, or when no renewal was confirmed in time. The
worker counts the lease from when it sent the claim or the last confirmed
renewal. This holds even after a stalled event loop or late Redis replies.
The worker then aborts only that claim's request and stops renewing it. It
also drops the claim's answer: nothing is acknowledged, retried or given
back for it. A sanitized warning names the queue, the message ID and
`reason: lease_lost` or `lease_overdue`. Frequent warnings mean that a
delivery or the event loop stalls longer than the visibility timeout.
Raise `visibilityTimeoutMs` or find the stall. The message is delivered
again once its lease lapses, so work the cancelled delivery did may
repeat.

### Health and diagnostics

`world.health()` answers whether this process is alive and ready, how far
its queue is behind, and how much pressure Redis is under. It reads only:
one script that runs with the `no-writes` flag, plus `INFO`. It starts no
consumer, opens no listener and never throws. What Redis does not answer
within 2 seconds, or refuses, comes back unknown.

```ts
// Your own routes, behind the app's own access control.
app.get('/livez', async (_req, res) => {
  res.sendStatus((await world.health()).live ? 200 : 503);
});
app.get('/readyz', async (_req, res) => {
  res.sendStatus((await world.health()).ready ? 200 : 503);
});
```

**Flags** (`health.flags`) hold independently, so concurrent faults stay
visible:

| Flag             | Holds when                                                                                                    |
| ---------------- | ------------------------------------------------------------------------------------------------------------- |
| `closed`         | `close()` finished                                                                                            |
| `draining`       | `close()` runs                                                                                                |
| `disconnected`   | The command connection did not answer the snapshot script                                                     |
| `starting`       | Consumers started, but no claim loop has finished yet                                                         |
| `pubsubDegraded` | Wakes are not subscribed (failed `SUBSCRIBE`, or the subscriber connection is down). Polling still claims     |
| `noTarget`       | The last claim loop found nothing to deliver to: no base URL or registered handler, or an unreachable app     |
| `pollStale`      | No claim loop got an answer for `2 × pollIntervalMs + 5 s`                                                    |
| `renewalStale`   | Deliveries are active and no lease renewal succeeded for a full `visibilityTimeoutMs` of time with a delivery |

`live` is false once closed, or when the claim loop or the renewals stall
while Redis still answers: a restart helps then. An unreachable Redis does
not fail liveness, because a restart does not bring it back. `ready`:

- A **producer** (`skipWorkers`, or a process whose consumers have not
  started yet) is ready when the command connection answers and the World
  is not closing.
- A **consumer** also needs a target, fresh polling, timely renewals and no
  `starting` flag. `pubsubDegraded` alone does not make it unready.

**Consumer** (`health.consumer`, once this process's consumers started;
ages by this process's monotonic clock, in ms): `activeDeliveries`,
`workerConcurrency`, `lastClaimLoopAgeMs`, `lastRenewalAgeMs`,
`oldestDeliveryAgeMs`, `subscribed`, `subscriptionFailures` and
`lastRecoveryAgeMs` (this process's last finished recovery sweep). A long
`oldestDeliveryAgeMs` with fresh renewals is a long-running step, not a
lost lease. `lastRenewalAgeMs` counts only time with a delivery: it does
not grow while the consumer is idle, and it keeps growing while renewals
fail, also across a lost delivery that is claimed again.

**Queue** (`health.queue`, from one script; absent when Redis did not
answer):

| Field                               | Meaning                                                                                                                        |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `eligible`                          | Messages due now that this process may claim: every deployment's under shared routing, only its own under `strict`             |
| `oldestEligibleAgeMs`               | How long the oldest eligible message has been due, by Redis `TIME`. `0` when nothing is eligible, so future timers never count |
| `scheduled`                         | Due later: delayed sends, retries and messages of a paused target                                                              |
| `inflight`, `expiredLeases`         | Leased messages (any process), and leases past expiry that no claim has returned yet                                           |
| `parked`, `oldestParkedAgeMs`       | Parked messages, and the oldest parking among the first 100 by id (`oldestParkedExact` says whether that was all of them)      |
| `gateDrains`                        | Runs whose gate still releases waiting messages                                                                                |
| `recoverySweeping`                  | A process holds the shared [recovery](#recovery-of-lost-wakes) sweep                                                           |
| `cleanupBacklog`, `cleanupLagMs`    | Finished runs whose waits and hooks are still being released, and how long the oldest has waited                               |
| `expireLagMs`, `purgeLagMs`         | How late the oldest retained hook expiry and payload purge are. These indexes use the World clock, as does `checkedAt`         |
| `clockSkewMs`, `clockUncertaintyMs` | Redis `TIME` minus this process's clock, ± half the round trip                                                                 |

Messages waiting behind their run's gate (`gated`, `pending`) are not
counted: no index holds them without a scan. `gateDrains` and the
`queue.reruns` and `queue.handoffs` counters show gate activity instead.

**Redis** (`health.redis`, from `INFO`; `CONFIG GET maxmemory-policy`
only when `INFO` lacks the policy; never `CONFIG SET`):

- `info`: `ok`, `denied` (the user may not run `INFO`, `NOPERM`) or
  `unavailable`. Every field below is absent when unknown.
- `usedMemoryBytes`, `maxMemoryBytes`, `headroomBytes`. A `maxmemory` of
  `0` means Redis sets no limit of its own: the host's memory or the
  provider's plan is the limit, so `headroomBytes` is absent. Watch the
  host or provider memory metric instead.
- `evictionPolicy` and `evictionPolicyStatus`: `safe` (`noeviction`),
  `unsafe` (any other policy) or `unknown`.
- `evictedKeys` since Redis started and `evictedSinceLastSample`: any
  eviction is lost data.
- `aofEnabled` and `persistenceFailing` (the last RDB save or AOF write
  failed).
- `role` (`primary` or `replica`), `connectedReplicas`,
  `replicaLagSeconds` (the largest lag a primary lists, in whole seconds)
  and, on a replica, `primaryLinkUp`.

Replication lag is absent on a standalone primary and on providers that
replicate outside `INFO` (many managed services hide replicas, or refuse
`INFO` and `CONFIG` to application users). Read the provider's own memory,
eviction, persistence and replication-lag metrics then; `info: 'denied'`
and `evictionPolicyStatus: 'unknown'` say that this fallback is needed.

**Sampling cost.** One `health()` call sends one `EVALSHA` (a few `ZCOUNT`,
`ZRANGE` and `ZCARD` calls, `TIME`, and at most 100 `HGET` for parked
messages) and, at most every 5 seconds, one `INFO` (calls in between reuse
the last one). On Redis 8.2.3 over loopback, with 1,000 eligible and 1,000
delayed messages, the script took 17 µs of Redis time per call
(`INFO commandstats`) and `health()` 0.06 ms at the median (0.11 ms p95)
with `INFO` reused. One `INFO` reply was 5.8 KB.

#### Diagnostics sink

Pass `diagnostics` to receive signals; without it the World records
nothing and starts no timer. A sink is code, so there is no environment
variable.

```ts
createWorld({
  diagnostics: {
    sink(batch) {
      for (const s of batch) metrics.record(s.name, s.value, s.labels);
    },
    flushIntervalMs: 10_000, // default
    sampleIntervalMs: 60_000, // default; 0 turns sampling off
  },
});
```

- **Batches.** Signals coalesce per series and reach the sink every
  `flushIntervalMs`, on one unref'd timer that the first signal starts and
  `close()` stops. A `counter` carries its increments since the previous
  batch, a `gauge` its latest value, a `timing` the sum (`value`), `count`
  and `max` of its observations, in milliseconds.
- **Isolation.** The sink runs outside every delivery. If it throws or
  rejects, `diagnostics.sink_failures` counts it. While a returned promise
  is pending, no other batch is sent and signals keep coalescing; at most
  256 series wait, and signals for new series beyond that are counted in
  `diagnostics.dropped`. `health().diagnostics` reports both and
  `sinkPending`.
- **Sampling.** Every `sampleIntervalMs` a used World runs `health()` and
  records it as the gauges below.
- **Allowlist.** Every name, unit and label value is fixed
  (`DIAGNOSTIC_METRICS`, exported). A value outside its list becomes
  `other`. Run ids, message ids, queue names, prefixes, URLs, payloads,
  tokens and error text never appear.

| Signal                                                      | Kind, unit         | Labels                                                                                                                              |
| ----------------------------------------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------- |
| `queue.claim_loops`                                         | counter            | `result`: `claimed`, `idle`, `failed`                                                                                               |
| `queue.claimed`, `queue.reruns`, `queue.handoffs`           | counter            | —                                                                                                                                   |
| `queue.retries`, `queue.target_pauses`                      | counter            | `reason`: a [failure reason](#delivery-failures-and-parked-messages); `rescheduled` is a handler asking to run later, not a failure |
| `queue.lease_losses`                                        | counter            | `cause`: `lost`, `overdue`                                                                                                          |
| `queue.parks`                                               | counter            | `reason`: a park reason                                                                                                             |
| `queue.redrives`                                            | counter            | `status`: a redrive status                                                                                                          |
| `queue.drain_timeouts`                                      | counter            | — (deliveries still running when `close()` stopped draining)                                                                        |
| `queue.subscription_failures`, `queue.renewal_failures`     | counter            | —                                                                                                                                   |
| `queue.delivery_time`                                       | timing, ms         | — (claim to settle, this process's clock)                                                                                           |
| `redis.script_calls`                                        | counter            | `script`: the script's fixed name; `result`: `ok`, `error`                                                                          |
| `redis.script_time`, `redis.script_reloads`                 | timing ms, counter | `script`. A `NOSCRIPT` resend is one call and one reload                                                                            |
| `recovery.sweeps`, `recovery.recovered`                     | counter            | `status` (sweeps): `swept`, `busy`, `later`, `lost`, `stopped`                                                                      |
| `maintenance.pages`, `maintenance.removed`                  | counter            | `task`: `cleanup`, `expire`, `backfill`, `purge`, `deleteData`, `deleteRuns`, `finishedBackfill`                                    |
| `maintenance.unresolved`                                    | counter            | `task`: `deleteData`, `deleteRuns` (runs kept for a stream not provably their own)                                                  |
| `maintenance.failures`                                      | counter            | —                                                                                                                                   |
| `health.live`, `health.ready`                               | gauge, flag (1/0)  | —                                                                                                                                   |
| `queue.depth`                                               | gauge, count       | `state`: `eligible`, `scheduled`, `inflight`, `expired_leases`, `parked`                                                            |
| `queue.oldest_eligible_age`, `queue.oldest_parked_age`      | gauge, ms          | —                                                                                                                                   |
| `queue.active_deliveries`, `queue.oldest_delivery_age`      | gauge, count / ms  | —                                                                                                                                   |
| `maintenance.lag`                                           | gauge, ms          | `task`: `cleanup`, `expire`, `purge`                                                                                                |
| `redis.memory_used`, `redis.memory_max`                     | gauge, bytes       | —                                                                                                                                   |
| `redis.evicted_keys`                                        | counter            | — (since the previous sample)                                                                                                       |
| `redis.replica_lag`                                         | gauge, s           | —                                                                                                                                   |
| `redis.clock_skew`                                          | gauge, ms          | —                                                                                                                                   |
| `redis.eviction_policy_unsafe`, `redis.persistence_failing` | gauge, flag        | — (absent when unknown)                                                                                                             |
| `diagnostics.dropped`, `diagnostics.sink_failures`          | counter            | —                                                                                                                                   |

Script metrics count every script call on the World's command connection.
Two Worlds that share a connection passed as `redis` see each other's
calls.

**Overhead.** Three alternating runs each of `BENCH_WORLDS=redis pnpm bench`
with and without a sink (Redis 8.2.3, one laptop, 200 runs per scenario,
1-second flushes and 5-second samples) sent the same Redis commands per run
(127, 173–174, 149–151 and 462–465 for the four scenarios) at the same Redis
CPU (2–9 %). Throughput and latency differences stayed inside the spread
between runs of the same setting (for example 38–61 runs/s with the sink and
43–49 without for three sequential steps; serial p50 21–27 ms with and
23–24 ms without for one step).

**Alerts.** The World does not choose service targets: owners set them.
The example thresholds below come from the same benchmark. In a burst of
200 runs on one process, `oldestEligibleAgeMs` peaked at 1.7 s,
`activeDeliveries` reached the 50-delivery limit, the oldest delivery was
1.0 s old, and `expiredLeases`, `parked` and every maintenance lag stayed
at 0, with 2 ms of clock skew. Scale them to your own workload.

| Condition (example threshold)                                              | First action                                                                                                      |
| -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `live` false                                                               | Restart the process; if it recurs, look for a blocked event loop                                                  |
| `ready` false on a consumer for 1 min                                      | Read `flags`: `noTarget` (base URL, handlers), `pollStale`, `renewalStale`, `disconnected`                        |
| `oldestEligibleAgeMs` above 10 s for 5 min (about 5× the burst peak)       | Add consumers or raise `workerConcurrency`; check that consumers are `ready`                                      |
| `expiredLeases` above 0 for longer than `visibilityTimeoutMs`              | A consumer died or stalls: check `live` on each worker                                                            |
| `queue.lease_losses` above 0 per hour                                      | A delivery or event loop stalls past the lease: raise `visibilityTimeoutMs` or find the stall                     |
| `parked` above 0                                                           | Fix the target, then [redrive](#delivery-failures-and-parked-messages)                                            |
| `queue.target_pauses` above 0                                              | The target refuses or fails: check its queue auth key and key prefix, or its errors                               |
| Any maintenance lag above 10 min                                           | No consumer runs maintenance: start one, or call `runMaintenance()`                                               |
| `evictedSinceLastSample` above 0, `persistenceFailing`, or `unsafe` policy | Page: data is lost or at risk. See [Redis recovery](docs/redis-recovery.md#signals-before-and-during-an-incident) |
| `headroomBytes` below 20 % of `maxMemoryBytes`                             | Add memory or prune retained history                                                                              |
| `replicaLagSeconds` above the recovery point objective                     | Hold planned failovers until it recovers                                                                          |
| `abs(clockSkewMs)` above 1 s                                               | Fix NTP: retention and rate decisions use each process's clock                                                    |
| `diagnostics.dropped` or `diagnostics.sink_failures` above 0               | Fix the sink: it throws, or blocks for longer than a flush                                                        |

### Hook retention and maintenance

A run's waits and hooks stop counting the moment it finishes. A write
to one of its waits answers not found. A hook whose token is not retained
becomes unreadable, its token can be claimed by another run, and a resume
or disposal answers as for a deleted hook. A retained hook stays readable
and keeps its token until `tokenRetentionUntil` (at most 30 days) passes,
judged by the World clock, the calling process's `Date.now()`. Then it
is released the same way. A running run keeps its hooks and tokens
whatever their retention says.

Deleting what was released is bookkeeping, and it runs in bounded pieces
so that no single Lua script holds Redis for long:

- **At the finish.** The finishing write releases at most 100 waits and
  hooks itself. It queues the rest in `<prefix>:run-cleanup`, with the
  run's progress in `<prefix>:{runId}:cleanup`. It indexes each retained
  hook by its retention end in `<prefix>:hook-expiry`.
- **Maintenance.** Every consuming process (workers enabled) runs turns of
  at most 8 scripts, each examining at most 200 items. It continues queued
  releases, deletes retained hooks whose retention ended, backfills
  hooks that no index covers and removes the payload copies of runs whose
  data expired (task `purge`, see
  [data retention](#data-retention-and-pruning)). With a
  [deletion setting](#deletion-settings) it also runs `finishedBackfill`,
  `deleteData` and `deleteRuns`. It repeats every 50 ms while work remains,
  else every 10 seconds. Each script checks the run and the hook again
  before it deletes anything. It removes a token or a hook ID's owner only
  while they still name that hook, so a later owner is never touched.
  Progress lives in Redis, so several processes can run maintenance at
  once, and a process that stops between pages is simply resumed by the
  next.
- **Workers disabled everywhere.** Nothing runs maintenance on its own.
  Call `world.runMaintenance()` periodically, for example from a scheduled
  job, until it returns `status: 'idle'`. Each call is one bounded turn
  that returns its pages (`task`, `examined`, `removed`, and for
  `deleteData` and `deleteRuns` also `unresolved`). `'more'` means
  work remains, and `'stopped'` means the World is closing.
- **Backfill.** Hooks written by earlier versions have no expiry index.
  Maintenance walks `<prefix>:hooks` in pages of 200 from a stored cursor
  (`<prefix>:hook-backfill`). It deletes released hooks of finished runs
  and indexes retained ones. Each completed pass rests for 24 hours.

**Coordinate every event writer when upgrading.** Pause and drain all
processes that can write events on the prefix, including web servers,
hook endpoints and producers with `skipWorkers: true`. Upgrade them together
before resuming writes. Older writers can append a wait completion or a
hook disposal after a run has ended while cleanup is pending. Before
rolling back, stop writes again and use the current version's
`runMaintenance()` until `ZCARD <prefix>:run-cleanup` is zero. Keep the
older writers offline until that check passes.

`hooks.list` examines at most 500 hook IDs per Redis script. It yields
between scripts until it finds a visible next row or reaches the end.
This keeps the dashboard navigable even across thousands of expired
entries. Listing a sparse index may still require many round trips until
maintenance catches up. The public cursor is the last returned hook ID.

In a local fixture, 100 finished runs each retained 100 hooks, 10,000 in
all, and the clock was then moved past every retention. Before this
change, listing one hook took one script of 51–60 ms that returned
nothing, and all 10,000 entries stayed indexed. The same lookup now
took 62–93 ms across 20 bounded batches, with no script over 8.1 ms.
Maintenance deleted every entry in 60 pages in 145–152 ms. A subsequent
list took 0.8–1.2 ms. Finishing one run with 10,000 open waits and 10,000
hooks took a single 112–118 ms script before. The finish now took under
2 ms, followed by 134 maintenance pages with no script over 3.4 ms.
A delivery held under a 300 ms lease during the large finish and cleanup
was acknowledged once with either version. These
samples come from Redis 7.0.15 and 8.2.3 in Docker on one laptop.

### Stream ownership and checked reads

`world.streams` is the SDK's contract: a stream is addressed by its global
name, and the run id only registers the name for `list(runId)`. These
methods are **trusted**. Any run id can read any name, and two runs can write
the same name. Keep them inside SDK code and never pass them a name that a
caller controls.

To read a run's streams for a user, authorize the run in your host first.
Then use `world.checkedStreams`. It takes the authorized run id and an
optional namespace, never a stream name. Checked calls reject empty run IDs,
unpaired surrogates and the Unicode replacement character because distinct
malformed IDs can encode to identical bytes in Redis. It derives the name the way the
SDK's `getWritable({ namespace })` does, and exports that as
`userStreamName(runId, namespace)`. Each read checks ownership in the same
Redis script that reads the bytes:

```ts
import { createWorld, isStreamAccessDenied } from 'better-world-redis';

const world = createWorld();

// `runId` comes from your own authorization check, never from the request.
export async function readRunOutput(runId: string, namespace?: string) {
  try {
    return await world.checkedStreams.get(runId, {
      namespace,
      startIndex: -50,
    });
  } catch (error) {
    if (isStreamAccessDenied(error)) return null; // answer 404
    throw error;
  }
}
```

`checkedStreams` offers `get` (live, negative `startIndex` allowed),
`getChunks` (cursor pages), `getInfo`, `list` (the run's own namespaces) and
`write`, `writeMulti` and `close`. A denial is a `WorkflowWorldError` with code
`STREAM_ACCESS_DENIED` (403) for reads or `STREAM_OWNERSHIP_CONFLICT` (409)
for writes. Its `reason` is for logs and should not be forwarded to users.
System streams, such as abort signals, `strm_…` stream values and health
checks, have no checked path. They stay internal to SDK code.

Each stream's meta hash (`<prefix>:stream:{name}:meta`) records ownership
next to `done` and `runId`:

| Fields                             | State                                 | Checked read                              |
| ---------------------------------- | ------------------------------------- | ----------------------------------------- |
| no `access`, no data               | absent                                | Empty open stream; a live reader waits    |
| `access=exclusive`, `owner`, `len` | exclusive                             | Allowed for `owner` only                  |
| `access=shared`                    | shared                                | Refused                                   |
| `done`/`runId` but no `access`     | unknown (written before this version) | Refused                                   |
| `pinned=1`                         | protected                             | As exclusive, and other runs cannot write |

- The first write or close of a new name records its run id as `owner`.
- A raw write from another run id marks the name `shared`. The name stays
  shared permanently, and the SDK write still succeeds.
- The first successful checked read pins the owner in the same script as
  the read, before any byte is returned. After the pin, writes and closes
  from any other run id are refused before anything changes. A checked
  write also pins the name.
- A pending checked reader waits for the first writer. It rechecks on
  every wake and fails when another run wrote first.
- The ownership check uses the resolved run id. A write whose run id is a
  promise is checked once the promise resolves.
- A marker that this version does not know, such as one written by a newer
  version, refuses both reads and writes.

`world.streamOwnership(name)` reports `absent`, `exclusive`, `shared`,
`unknown` or `unsupported`, with `owner` and `pinned`. It is trusted and
accepts any name, so use it for operators and cleanup only. To find ambiguous
legacy entries, scan `<prefix>:stream:{*}:meta` and look for hashes without
`access`. Leave those streams refused to checked readers. Grant access only
after you establish ownership out of band, for example by copying the bytes
into a new stream with a checked write. The unknown stream keeps the run's
canonical name, so the copy has to go to another namespace of that run. The World never upgrades unknown
streams on its own.

**Rollout.** Versions before this one ignore the markers. They can append to
a pinned name. A checked read notices such an append, because `len` or
`runId` disagrees, and refuses the name as shared. The bytes are still
stored, though. A stream that both versions wrote during the rollout, even
under one run id, is shared for good, so the streams of runs in flight
during the rollout stay refused to checked readers. Upgrade every process that writes streams on a prefix
before you serve checked reads from it. Keep older writers off that prefix
afterwards. Downgrading removes `checkedStreams`, so a downgraded reader can
only use the trusted raw path. Do not downgrade a process that serves user
reads. Bytes that were already delivered cannot be recalled.

### Data retention and pruning

A run started with the attribute `$retention: '0'` (the SDK's
`experimental_retention: 0`) keeps its payloads only while it runs. Only
the literal `'0'` counts (`readRunRetention` from `@workflow/world`). A
missing, malformed or unsupported value, such as `'1d'`, keeps the default
retention, and an unsupported value is logged once. The policy is fixed
when the run is created (the run hash field `retention`). A later
`$retention` change that would reverse it is refused with 409
`RETENTION_FIXED`.

**At the finish.** The script that commits `run_completed`, `run_failed` or
`run_cancelled` also expires the run's payloads, in the same atomic step:

- It stores the status but not the output or error, and stamps `expiredAt`.
- It deletes the run's input, output, error, execution context and dynamic
  workflow code, and its snapshot.
- It queues physical cleanup in `<prefix>:run-purge`.

From that write on, every read path returns the metadata only. This covers
`runs.get`, `list` and `getMany`, `events.get` and `list` (each event keeps
its type, ids and timestamps), steps, hook metadata, streams (closed and
empty) and snapshots (none). `runs.get` returns `expiredAt`, so the SDK
answers `RunExpiredError` for the run's result. Expiry is never undone, and
multi-call responses check expiry after fetching their payloads. A live
reader of a zero-retention stream checks each chunk on demand, and so does
a reader of a stream whose run is not created yet, because that run may
still declare zero retention. A read already served by Redis can still
arrive after the finish. A reader of a run with default retention fetches
ahead while the run is running, up to 1,000 chunks or 512 KiB. If that run
then finishes and its data is deleted on request before the consumer has
taken that batch, the reader still hands the batch out. It holds nothing
fetched after the run finished. Writes that
arrive later store no payload.

- A late `step_completed` or `step_failed` records the step's status only.
- A late stream write is dropped, and a late snapshot is not saved.
- A message enqueued for the run is not written, and a queued one is
  deleted when it is claimed instead of being delivered.

**Physical cleanup.** Maintenance then removes the stored copies in bounded
pages targeting 200 items each. Redis scan counts are hints. Progress is
kept in `<prefix>:{runId}:purge` so another worker can continue. Cleanup
visits the following records in order.

1. Step input, output and error.
2. Hook metadata.
3. Hook resume digests.
4. The run's queue messages (`<prefix>:{runId}:msgs`), including gated and
   parked ones.
5. Its streams.
6. The event payload hash.

The first cleanup on a prefix also rebuilds missing indexes for older
queue messages and hook resumes before step 3. Grant `SCAN` on the primary.
This one-time pass filters by prefix but scans the whole database in pages.
Workers share the cursor in `<prefix>:purge-backfill`. On a large database
a deletion may return `deletion_in_progress` while this runs. Upgrade all
writers before the first cleanup so new records always have index entries.

A handler with a live lease already has the body. Its next heartbeat or
settlement discards the message and releases its gate without another
delivery. If the handler disappears, cleanup checks again after five seconds
and removes the message once its lease lapses. Queue receipts keep only
digests and short replies.

**What stays.** The run, step, event and hook records with their ids,
statuses, timestamps and attributes. A retained hook keeps its token until
`tokenRetentionUntil`, so it still excludes other claimants. A hook resume
keeps its decision but loses its digest, so a repeated `resumeHook()` with
the same `resumeId` returns the committed event.

**Streams need an exclusive owner.** Cleanup deletes a stream's bytes only
when [`stream_ownership`](#stream-ownership-and-checked-reads) reports the
name `exclusive` to the run, checked in the same script as the delete. A
shared, unknown or unsupported name is kept whole and the run's cleanup is
flagged `unresolved`. To keep that case from arising, a zero-retention run
must own its streams from the start:

- Its creation (direct or resilient `run_started`) is refused with 409
  `RETENTION_OWNERSHIP_UNPROVEN`, before anything is written, when its
  default stream or any name written under its id before creation is not
  absent or its own. More than 256 such names also refuses it.
- An absent default name is reserved, empty, in the same script. Its names
  are pinned, so writes from any other run id are refused from then on.
- Its own later writes to a name that is not absent or its own are refused
  (`STREAM_OWNERSHIP_CONFLICT`). Because of the reservation,
  `streams.list(runId)` of such a run includes its default stream even
  before the first write.

**Deleting on request.** `world.runs.deleteDataMany({ runIds })` takes 1–100
unique ids and answers in request order with a summary:

| Outcome           | When                                                                                                   |
| ----------------- | ------------------------------------------------------------------------------------------------------ |
| `deleted`         | This request's deletion completed. Reported once; later calls answer `already_deleted`                 |
| `already_deleted` | The data was gone already: zero retention, or an earlier deletion                                      |
| `skipped`         | The run has not finished (`reason: 'run_not_terminal'`, `status`); nothing changed. Cancel it first    |
| `not_created`     | A start candidate cancelled before its run existed; what it wrote under its id is deleted              |
| `not_found`       | No such run                                                                                            |
| `failed`          | `deletion_in_progress` (retryable): work remains, its progress is stored, and maintenance continues it |
|                   | `stream_ownership_unproven` (not retryable): a stream of the run is not provably its own; see below    |
|                   | `internal_error` (retryable): Redis or a script failed                                                 |

Before it expires anything, a deletion checks every stream name registered
under the run and pins the exclusive ones. If any name is shared, unknown
or unsupported, it answers `failed` with `stream_ownership_unproven` and
the run keeps all its data. Resolve such names out of band (see
[stream ownership](#stream-ownership-and-checked-reads)), then retry.
Every stream written by a version before stream ownership is `unknown`, so
a run from such a version that wrote a stream is refused this way. Once you
have established that a name holds only that run's bytes, remove
`<prefix>:stream:{<name>}:meta` and `<prefix>:stream:{<name>}:chunks`; the
retry then deletes the run's data. A cleanup already flagged `unresolved`
is looked at again on every request and completes once the kept name is
gone. Each
request spends at most 16 bounded scripts on a run. Then it answers
`deletion_in_progress`, and maintenance or the next request finishes the
work.

**Operator pruning.** `scripts/prune.mjs` lists, and with `--apply`
deletes, the payloads of finished runs on one prefix. It needs `dist/`
(`pnpm build`) and reads `WORKFLOW_REDIS_URL` or `--url`:

```sh
# Dry run (the default): counts by state, no writes.
node scripts/prune.mjs --prefix workflow --before 2026-01-01T00:00:00Z
# Delete the payloads of runs finished before the cutoff.
node scripts/prune.mjs --prefix workflow --before 2026-01-01T00:00:00Z --apply
```

`--prefix` is always required, and `--apply` also requires `--before`.
Use a UTC date (`YYYY-MM-DD`) or an ISO timestamp with seconds and an
explicit time zone, such as `2026-01-01T00:00:00Z`.
`--limit` bounds the runs examined per invocation (default 1,000), and the
JSON output's `nextCursor` continues with `--cursor`. The output holds
counts and the cursor, never payloads. It counts `legacyZeroRetention`
runs: runs that asked for `$retention: '0'` before this version, whose data
was kept. Pruning them with a cutoff is the migration step, and nothing
deletes historical data on upgrade. A run from an earlier version that
wrote a stream fails with `stream_ownership_unproven` until that stream is
resolved as described under "Deleting on request"; a run without streams
prunes directly. The exit code is 1 when a deletion
failed. Run it again, or look for `unresolved` runs.

**Upgrade order.** Earlier versions ignore `$retention` and the expiry
marker:

- An older reader can return payloads until physical cleanup finishes.
  An older writer can append to a pinned stream, leaving it `unresolved`.
- An older event writer creates zero-retention runs that keep their data.
- An older worker delivers messages the purge has not reached.
- A message an older producer enqueues after the prefix's first purge is
  not registered under its run until an upgraded worker claims it. If the
  run's data is deleted before that, the deletion can answer `deleted`
  while the message's body is still stored. The body is discarded, unread,
  when the message comes due. A hook resume recorded by an older writer in
  that window keeps its dedupe digest, which is a hash and not the payload.

Upgrade every process on the prefix, including producers with
`skipWorkers: true`, before relying on zero retention. Do not downgrade
afterwards: an older version would accept writes and deliveries for
expired runs, and its unguarded paths would serve whatever cleanup has not
removed yet.

**Backups and replicas.** Deletion removes keys from the live dataset and
nothing else. The primary's own AOF holds the deleted bytes until its next
rewrite, and its RDB file until the next save. Freed memory is not zeroed.
A replica holds them until it has applied the deletion, and one that is cut
off keeps them. `MONITOR` and `SLOWLOG` capture script arguments, which
include payloads, while they are written. RDB and AOF backups still hold
the bytes until they age out. Restoring a backup from before a deletion restores the payloads
too. Test restores before you point readers at them. `expiredAt` and the
cleanup's `doneAt` record logical expiry and physical cleanup separately.

#### Deletion settings

By default nothing is deleted on a schedule. Two settings, each off until
you set it, make maintenance delete finished runs a set time after they
finished:

```ts
createWorld({
  retention: {
    deleteDataAfterMs: 7 * 24 * 60 * 60 * 1000, // payloads after 7 days
    deleteRunAfterMs: 30 * 24 * 60 * 60 * 1000, // everything after 30 days
  },
});
```

Or `WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS` and
`WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS`, in milliseconds; an option wins over
its variable. Each is an integer from 60000 (one minute) to
8640000000000000 (the largest offset a JavaScript `Date` holds). The value
is compared with timestamps and is never used as a timer. With both set,
`deleteRunAfterMs` must be at least `deleteDataAfterMs`. A value that is
set but invalid (`7d`, `1e6`, below the minimum) makes `createWorld` throw
instead of turning deletion off or making it delete sooner.

**When a run is due.** Its status is `completed`, `failed` or `cancelled`
and `completedAt + setting <= now`, where `now` is the World clock of the
process running maintenance (its `Date.now()`). The boundary counts as due.
A run that is not finished, or whose `completedAt` is missing or not a
number, is never touched. Every decision is made again in the Lua script
that deletes, from the run's stored status and `completedAt`.

**`deleteDataAfterMs`** deletes the run's payloads, the same way
`runs.deleteDataMany` does and with the same code: the stream check, then
logical expiry (`origin: 'policy'` in the purge record), then physical
cleanup by the `purge` task. Everything listed under "What stays" above
stays. A run whose streams are not provably its own keeps all its data; it
is counted as `unresolved` and looked at again every hour. Once a run's data
is deleted, this setting never looks at it again.

**`deleteRunAfterMs`** deletes everything about the run, in this order,
each step resumable by any process:

1. Its payloads, as above, then their physical cleanup. A delivery holding
   a live lease on one of its messages is waited for.
2. Its waits and hooks. A hook whose token is still retained keeps the
   whole run until `tokenRetentionUntil`, because the token must keep
   excluding other claimants. The payloads are already gone by then.
3. Its streams that are exclusively its own. A stream name that names the
   run but is not provably its own keeps the whole run, counted as
   `unresolved` and looked at again every hour. Resolve it as described
   under "Deleting on request".
4. The run's record and its entries in the run indexes, in one script.
   From this point the run reads as one that never existed.
5. Its remaining keys, in pages: event log, correlation lists, steps,
   resumes, hooks and their indexes.

What a deleted run leaves is its purge record, `<prefix>:{runId}:purge`,
cut down to `expiredAt` and `deletedAt`, for 30 days. While it is there, a
writer that still holds the id (a step that outlived its run, a retried
start) is refused, as in the table below, instead of writing keys nothing
would delete. Redis expires the record 30 days after the deletion; from
then on no key of the prefix names the run, and its id reads and is written
as one that was never used. The full key-by-key list is in
`src/lua/run-retention.ts`. Other
runs' own records can still name a deleted run: a run whose hook the
deleted run force-claimed keeps its `claimed` record and `hook_disposed`
event, and payloads can hold run ids.

After deletion, while that record lasts:

| Call                                                                                         | Answer                                                            |
| -------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `runs.get`, `events.create` (`step_*`, `hook_*`, `wait_*`, `run_failed`, `run_cancelled`, …) | `WorkflowRunNotFoundError`; nothing written                       |
| `runs.list`, `hooks.list`                                                                    | The run and its hooks are not listed                              |
| `hooks.get`, `hooks.getByToken`                                                              | Not found                                                         |
| `events.create` `run_created`, resilient `run_started`                                       | 409 `START_HOOK_CANDIDATE_CANCELLED`: the id is not created again |
| `runs.deleteDataMany`                                                                        | `not_found`                                                       |
| A stream write, a snapshot                                                                   | Dropped, as for a run whose data expired                          |
| `queue()` for the run                                                                        | Not stored; a queued message is discarded when claimed            |

Whatever reads a run after it finished must do so within the setting: a
caller that asks for a result (`getRun(id).returnValue`), a dashboard, a
parent that awaits a child. After `deleteDataAfterMs` the run's input and
result are gone; after `deleteRunAfterMs` the run is, and the read gets not
found. Set each longer than the slowest of those readers.

**Enabling deletes old runs at once.** The first maintenance turn with a
setting indexes every finished run already on the prefix
(`finishedBackfill`, in pages) and deletes the ones older than the setting
straight away. To see what that is, use `scripts/prune.mjs` without
`--apply` first, or start with a long setting and shorten it.

**Every process that runs maintenance deletes by its own setting.** In a
fleet, the shortest setting of any process that runs maintenance wins.
A process without a setting deletes nothing but still indexes the runs it
finishes once any process has turned a setting on, so mixed fleets find
every run. Give every process the same values. A process logs one line
when its maintenance starts deleting, naming its settings. With workers
disabled everywhere, deletion happens only when you call
`world.runMaintenance()`.

To stop deleting, remove the settings from every process. Finishes keep
adding an entry to `<prefix>:run-finished` while `<prefix>:retention-on`
exists: once no process has a setting and `ZCARD <prefix>:run-deleting` is
zero, delete `retention-on`, `run-finished`, `run-kept` and `run-deferred`.

**Watching it.** With a [diagnostics sink](#health-and-diagnostics):
`maintenance.removed` with `task` `deleteData` (runs whose payloads were
deleted) and `deleteRuns` (runs deleted whole), `maintenance.pages`, and
`maintenance.unresolved` (runs kept for a stream). In Redis:
`ZRANGE <prefix>:run-finished 0 0 WITHSCORES` is the oldest finish not yet
handled, `ZCARD <prefix>:run-deferred` counts runs waiting for a retained
hook, a live delivery or a stream, and `ZCARD <prefix>:run-deleting` counts
deletions past step 4.

**Cost.** Measured with `BENCH_FOOTPRINT=1 BENCH_FOOTPRINT_RETENTION=on
pnpm bench -t footprint` against the same bench with the setting off, Redis
7.0.15 and 8.2.3, one laptop:

- With no process ever having a setting, a finish runs one more `EXISTS`
  and stores nothing.
- On, with nothing due: each finished run has an entry in
  `<prefix>:run-finished`, 126 to 134 bytes per run in an index of 2,000
  runs (97 to 165 bytes in the bench scenarios). The `EXISTS` and `ZADD`
  commands of the finish took a median of 3.2 µs per finish (7.0.15) and
  4.6 µs (8.2.3), against 2.5 µs and 3.0 µs for the `EXISTS` calls the
  finish makes with it off; the whole finish script varied from 50 to
  200 µs between rounds either way. An idle process went from 17 to 19
  Redis commands per second.
- A run whose data `deleteDataAfterMs` deleted moves to an entry of the
  same kind in `<prefix>:run-kept`, which stays until `deleteRunAfterMs`
  deletes the run (for good, with `deleteDataAfterMs` alone).
- After `deleteRunAfterMs`, a run keeps one key for 30 days: 200 bytes
  (7.0.15) or 176 bytes (8.2.3), against 24 to 27 KB kept by deleting the
  data of a 15-step run. After the 30 days it keeps nothing.

### Run encryption

Off by default. When it is configured, the World gives the Workflow SDK one
32-byte key per run (`getEncryptionKeyForRun`, both overloads). The SDK
then encrypts and authenticates the payloads it serializes with
AES-256-GCM, and Redis stores ciphertext. The World does not encrypt
anything itself, and the key and its secrets are never written to Redis.

**What is encrypted.** The fields the SDK serializes: workflow input and
return value, step input and output, hook metadata and hook payloads,
stream chunks, and run errors. The test suite starts real runs on two
World processes and searches Redis for unique markers in each of these
fields. It finds none for encrypted runs and finds all of them for
plaintext runs.

**What stays readable.** Everything the World needs to route and order
work: run, step, event, hook, stream and message ids, workflow and step
names, statuses, timestamps, deployment ids, attributes (including
`$retention`), hook tokens, stream names, queue message bodies, event types
and correlation ids, error codes, the run's `executionContext` (trace
context and SDK feature flags), snapshot metadata, the run's public key,
and the size and timing of every payload. Everything a process without the
key provider writes is plaintext too. Encryption is not access control. Every process that holds the
ring can read every run.

**Configuration.** Pass `encryption` to `createWorld()`, or set all three
`WORKFLOW_REDIS_ENCRYPTION_*` variables. The SDK creates its own World by
calling this package's `createWorld()` without arguments, so an app that
lets the SDK load the World (`WORKFLOW_TARGET_WORLD`) must use the
variables. The `encryption` option reaches only a World you construct and
hand to the SDK yourself. If only some of the variables are set, or one is
set but blank, the World refuses to start: an empty value is what a failed
secret lookup produces, so it never means "off". Leave all three unset only
on a prefix that never had encrypted runs. Once encrypted runs exist there
is no off switch: a process without the settings is one of the
incompatible processes described below. Startup errors name key
versions and digests, never a secret, and never a field name the schedule
or `keys` should not have, because a misplaced secret would be printed.

- `schedule`: the key schedule. It is not secret. It has a `domain`, which
  is bound into every key and must never change, an `activationAt`, and the
  ordered `versions`. Each version has an `id`, an `effectiveAt`, a `check`,
  and an optional `retired`.
- `scheduleSha256`: `runKeyScheduleSha256(schedule)`. Pin it with the
  deployment configuration, not next to the schedule source. A schedule
  with an entry dropped, moved or changed does not match it.
- `keys`: the secret ring, mapping each version id that is not retired to
  at least 32 random bytes (raw or standard base64). It must have one entry
  per such version and no other entries. Each secret must match its
  version's `check`.

`createWorld()` validates all of this. It throws `RunEncryptionError`
(`ENCRYPTION_CONFIG_INVALID`) for a malformed schedule, a duplicate or
unordered version, a digest mismatch, or a missing, extra, reused, short
or wrong secret. The SDK's world loader replaces that error with a generic
"Invalid target world module", so the World also logs the reason to
stderr. Messages name versions, run ids and digests, never key material.

To create a schedule, generate each secret in your secret manager and
compute its check and the digest with the exported helpers:

```ts
import { runKeyCheck, runKeyScheduleSha256 } from 'better-world-redis';

// `secret` comes from your secret manager; never from source or Redis.
const schedule = {
  format: 'better-world-redis/run-key-schedule@1',
  domain: 'my-app-production',
  activationAt: '2027-02-01T00:00:00Z',
  versions: [
    {
      id: 'k2027a',
      effectiveAt: '2027-02-01T00:00:00Z',
      check: runKeyCheck(secret, {
        domain: 'my-app-production',
        version: 'k2027a',
      }),
    },
  ],
};
const scheduleSha256 = runKeyScheduleSha256(schedule);
```

**How a key is selected.** Only the run id and the schedule decide. Wall
time, the deployment and the call site do not. `start()` mints the run id
as `wrun_` and a ULID, and the ULID encodes the run's creation time:

- A run created before `activationAt` has no key. It is a plaintext run.
- A later run uses the last version whose `effectiveAt` is not after its
  creation time.
- Its key is `HKDF-SHA-256(IKM = the version's secret, salt =
  "better-world-redis/run-key/v1", info = "better-world-redis/run-key/v1"
  0x00 "run" 0x00 domain 0x00 version 0x00 runId, L = 32)`, with every
  string in UTF-8. A version's `check` is the same construction with
  `"key-check"` in place of `"run"`, the run id left out, and `L = 16`.

So every process resolves the same key before the run exists, during
replay and from a stream reader. A run id that is not `wrun_` followed by
an uppercase ULID is refused (`ENCRYPTION_RUN_ID_INVALID`), never treated as
plaintext. A run whose version is retired is refused too
(`ENCRYPTION_KEY_RETIRED`).

**Activation.**

1. Choose an `activationAt` far enough ahead to cover the whole deploy
   plus the largest clock skew between processes.
2. Deploy the key-aware build with the schedule, the digest and the
   complete ring to every process on the prefix before that time. This
   includes producers with `skipWorkers: true`, CLIs and observability
   readers.
3. Make sure no other build still runs on the prefix. The next paragraph
   explains why.

Runs created before activation stay plaintext and keep replaying
normally. The SDK reads plaintext payloads with a key present.

**Incompatible processes.** Reject them before cutover. The World cannot
protect against them:

- A build without the key provider runs an encrypted run's first delivery
  without a key. The SDK fails the run (`run_failed`,
  `RuntimeDecryptionError`) instead of continuing in plaintext.
- A build without the key provider that starts runs stores their input in
  plaintext.
- A process whose schedule lacks the newest version selects the previous
  one. It fails the run and stores the run's error under the wrong key, so
  the error can no longer be read.

The suite covers the first case. The last one was seen in a development
run. In every case the run stays failed after the process is replaced.
Only runs that the process never touched recover.

**Rotation.** Add a version with a future `effectiveAt`, its `check` and
its secret. Recompute the digest, and roll the new schedule, digest and
ring out to every process before that time. A process that is still on
the old schedule at that time creates the third case above. Keep every
earlier version.

**Retirement.** Remove a version only after every run that uses it, its
retained data and every backup that holds that data have expired or been
deleted. Then mark it `retired: true`, remove its secret, and roll out the
new digest. The newest version cannot be retired. After maintenance has
purged a [zero-retention](#data-retention-and-pruning) run, it needs no key:
its result reads as `RunExpiredError` even with its version retired.
Retained runs of a retired version fail with `ENCRYPTION_KEY_RETIRED`.

**Rollback.** Roll back only to a key-aware build that has the same
schedule and every version that is still needed. Never roll back to a
build without the key provider after activation.

**Clock skew.** A run's version comes from the clock of the process that
started it. A process whose clock is slow can create plaintext runs just
after activation, or runs on the previous version just after a rotation.
Every process still agrees on that choice, so such runs stay readable.
Keep clocks synchronized and leave a margin around each boundary.

**Secrets, loss and recovery.** Keep the ring in a server-side secret
store, and pass it through the environment or the `encryption` option
only. The World holds the secrets in memory and never writes them to
Redis, to its configuration, to errors or to logs. If a version's secret
is lost, every retained run of that version, in Redis and in every
backup, cannot be read again. Include the ring in restore drills: a
restored backup needs every version its runs use. Encryption does not
shorten retention. Backups still hold ciphertext until they age out.
Review the SDK's serialization after each upgrade, because the encrypted
fields are the SDK's choice.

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
- **Fan-out.** The SDK's optional `queueBatch` is not implemented. The SDK
  then publishes a fan-out's step messages as concurrent `queue` calls,
  which auto-pipelining sends in one round trip. A batched script (one call
  per 16 messages) was built and measured in December 2026 on local Redis
  7.0.15 and 8.2.3, then withheld:
  - Publishing alone was faster: 16% for 16 messages and 25% for 64, with
    1 to 3 messages unchanged.
  - End to end the gain was not shown. A workflow with one 64-step fan-out,
    at the SDK's default settings, completed about 1 ms sooner out of 47 ms
    (400 paired runs per mode on each version). The same two servers
    differed by as much on a one-step workflow, which sends no batch.
    Throughput over 20 blocks of 200 runs per mode did not change
    measurably, because the app processes are the bottleneck.
  - Redis commands per 64-step run fell by about 4%.

  `BENCH_FANOUT_SERVER=1` repeats the end-to-end comparison on a build that
  offers the method.
- **Event batches.** `events.createBatch` is implemented. Without it, on a
  spec 10 run the SDK writes a suspension's step and wait events one
  `events.create` at a time, each after the one before, because the in-band
  fence allows one write in flight. With it, a suspension's creations go out
  as one script call (up to 64 events), and run-ahead joins a step's
  outcome with the next step's start. Measured end to end in December 2026
  on local Redis 7.0.15 and 8.2.3, at the SDK's default settings, servers
  with the method against servers without it (8 fresh server pairs per
  version, 800 paired runs per mode each, one run at a time):
  - A run with one 64-step fan-out completed 11% to 12% sooner (6 to 7 ms
    of 55 to 60 ms), ten sequential steps 8% sooner (about 2 ms of 21), and
    three fan-outs of five steps 5% sooner (about 1.4 ms of 29). Each
    interval excluded zero on both versions, and pairs of identical servers
    differed by less than 2.6%.
  - A run with no step or one step did not change.
  - Throughput under load did not fall: the 64-step fan-out moved +3% and
    +5%, within or just outside the noise of identical servers.
  - Redis round trips per 64-step run fell from about 400 to about 350.

  `BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=createBatch` compares servers with
  and without the method.
- **Live events.** The SDK's optional `events.subscribe` is not
  implemented. With it, an orchestrator delivery that waits on a background
  step, a hook or a wait due soon stays alive for up to 5 seconds (the
  SDK's default linger) and reads the outcome from the log as soon as it is
  committed, instead of suspending until the queue wakes its run. A feed
  (a hint on pub/sub, the data read from the log) was built and measured
  end to end in December 2026 on local Redis 7.0.15 and 8.2.3, at the
  SDK's and the World's default settings, then withheld:
  - One run at a time, three fan-outs of five steps completed 7% to 8%
    sooner and ten sequential steps 3% to 8% sooner. A 64-step fan-out was
    6% to 7% slower and a one-step run 4% to 6% slower.
  - Under load it collapsed. With 200 runs started together, three
    fan-outs of five steps fell from about 64 runs per second to 2, and the
    64-step fan-out from 23 to 8, in every server pair. A waiting
    orchestrator keeps its queue slot, so a burst fills all 50 slots of a
    process (`workerConcurrency`) with orchestrators waiting for steps that
    no slot is left to run, until the linger ends. With 500 slots and
    100-run blocks the same build was faster than without the feed (132 to
    139 runs per second against 88 to 116, one server pair).
  - Redis commands per run rose by between a quarter and almost four times (a one-step
    run from 7 to about 26): a subscription reads every event committed
    while it is open, including the delivery's own writes, and every event
    write publishes a hint whether or not anybody listens.

  `BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=subscribe` repeats the comparison
  on a build that offers the method.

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
BENCH_DIAGNOSTICS=1 BENCH_WORLDS=redis pnpm bench  # with a diagnostics sink
BENCH_FANOUT=1 BENCH_WORLDS=redis pnpm bench -t 'queue fan-out|report'
BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=createBatch pnpm bench -t 'A/B'  # end-to-end A/B
BENCH_FOOTPRINT=1 pnpm bench -t footprint    # Redis bytes, CPU and process memory per run
```

### Memory and storage

What a run costs to keep and to execute, measured in December 2026 with
`BENCH_FOOTPRINT=1 pnpm bench -t footprint` on one laptop, local Redis
7.0.15 and 8.2.3, 200 runs per scenario started together, with the
upstream test workflows (payloads of a few dozen bytes). Redis bytes are
`MEMORY USAGE` of every key the run left.

| Run                   | Keys | Redis bytes, default settings | With the settings below | Redis CPU     |
| --------------------- | ---- | ----------------------------- | ----------------------- | ------------- |
| 1 step                | 8    | 5.7 to 6.0 KB                 | 3.8 to 4.1 KB           | 0.5 ms        |
| 3 sequential steps    | 12   | 10 to 11 KB                   | 6.8 to 7.3 KB           | 0.6 ms        |
| 15 sequential steps   | 35   | 37 to 40 KB                   | 24 to 26 KB             | 1.3 to 1.7 ms |
| 3 fan-outs of 5 steps | 51   | 43 to 45 KB                   | 29 to 31 KB             | 3.7 to 4.9 ms |

- **Per step.** A step costs about 2.5 KB with small payloads: its record,
  its events (two or three), and their indexes. One million finished
  15-step runs hold about 40 GB at Redis's default settings.
- **Payloads are stored twice.** A step's input and result are kept in the
  step record and in the event log, and a run's input and output in the run
  record and in the log. One run with four 256 KiB payloads stored 2.13
  times their size. Budget Redis memory at about twice the payload bytes.
- **Nothing expires on its own by default.** A finished run stays whole
  until it is started with zero retention, its data is deleted, or a
  [deletion setting](#deletion-settings) deletes it
  ([data retention and pruning](#data-retention-and-pruning)). Deleting
  data removes payloads, not records: of a 15-step run with small payloads
  it freed 13 KB and kept 24 to 27 KB (17 to 19 KB with the settings below).
  Runs with large payloads free most of their bytes. Without
  `deleteRunAfterMs`, plan capacity for the records of every run ever
  started on the prefix, and prune on a schedule. With it, a deleted run
  keeps one key of about 200 bytes for 30 days and then nothing, and each
  finished run waiting for it costs about 130 bytes of index.
- **Queue messages and receipts** do not accumulate: a delivered message
  is deleted, and receipts expire.

**Redis settings that save memory.** Redis stores a small hash compactly
only while every value is at most 64 bytes (`hash-max-listpack-value`).
Step records, run records and event metadata are just over that, so each
takes two to three times the space it needs. With

```conf
hash-max-listpack-value 1024
hash-max-listpack-entries 64
```

the same runs took 33% to 36% fewer bytes on both versions, with no
measurable change in Redis CPU or throughput. Lowering the entries limit
from its default of 512 matters as much as raising the value limit: a
compact hash is searched linearly, so reading 100 events from a compact
log of 500 cost 240 µs of Redis time instead of 5 µs, and with the limit
at 64 a log longer than that goes back to the fast encoding (reading a
whole compact log of 64 cost 13 µs). The settings are server-wide, so check other data on a shared
Redis. A managed service may fix them.

**The app process.**

- The World keeps nothing per finished run. The test server's heap after a
  garbage collection was 57 to 62 MiB after 20 runs and after 800.
- Under load the process's memory is the SDK replaying workflows, not the
  World. With 200 runs started together the process peaked at 1.6 to 1.9
  GiB of resident memory, and the SDK's Local World peaked the same on the
  one-step scenario (851 MiB against 848 MiB). In an allocation profile of
  the fan-out scenario this package, ioredis and cbor-x made 3% of the
  bytes allocated. One of nine such runs ended with the test server out
  of memory at Node's default heap limit, so give a process that takes
  bursts of fan-out runs a larger heap (`--max-old-space-size`) or put
  more processes behind the queue. Lowering `workerConcurrency` to 10 did
  not lower the peak.
- An idle process costs Redis about 17 commands per second, counting the
  ones its scripts run (the claim poll every 500 ms, maintenance and
  recovery checks): under 0.01% of a Redis core and about 0.02% of an app
  core.
- What the World buffers is bounded: a stream reader holds one batch
  (at most 1,000 chunks or 512 KiB), a stream append carries at most 1 MiB
  of queued writes, and the diagnostics sink at most 256 pending series.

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

Set `WORKFLOW_REDIS_EXPECT_VERSION` to make the run fail unless the server's
`redis_version` is that version or starts with it (`7.0` matches `7.0.15`).
CI (`.github/workflows/ci.yml`) runs lint, typecheck, build and the full suite
once per Redis line in a matrix: `redis:7.0.15-alpine`, the oldest supported
line, and `redis:8.2.3-alpine`. The patches are pinned, so bump them on
purpose. Each leg then requires the fault suite from the run's JSON report
(`scripts/release-gate.mjs suite`): `test/lost-reply.test.ts`,
`test/worker-crash.test.ts` and `test/deployment-recovery.test.ts` must each
have run with at least one passing test, no failure and no skip. A second
matrix runs the [soak](docs/redis-recovery.md#soak) smoke profile on each line,
on a `redis-server` binary copied from the pinned `redis:<version>` image. The
`Lint, typecheck, build, test` check passes only when every Redis and soak leg
passes, and fails when a leg fails, is cancelled or is skipped. The release
workflow calls the same workflow before it publishes. To run both legs
locally, use one disposable server per version:

```bash
docker run -d --rm --name redis-7015 -p 127.0.0.1:56370:6379 redis:7.0.15-alpine
docker run -d --rm --name redis-823 -p 127.0.0.1:56382:6379 redis:8.2.3-alpine
pnpm build
WORKFLOW_REDIS_URL=redis://127.0.0.1:56370 WORKFLOW_REDIS_EXPECT_VERSION=7.0.15 pnpm test
WORKFLOW_REDIS_URL=redis://127.0.0.1:56382 WORKFLOW_REDIS_EXPECT_VERSION=8.2.3 pnpm test
docker stop redis-7015 redis-823
```

A local pass on both servers is local evidence only. It does not show the
hosted CI result, which comes from the GitHub Actions run of the commit.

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
exits non-zero when any test fails, and when no test passed: an empty lane
proves nothing.

For release evidence, `--evidence <file>` writes what was tested as JSON:
the commit and whether the tree was clean, the package name and version as
packed and as installed from the tarball, the tarball's sha256, the
upstream commit, the app, VM and lane, Node.js, and the passed, failed and
skipped counts. `--expect-commit <sha>` fails unless `HEAD` is that commit
with a clean tree, and `--package-version <v>` packs the package as that
version (package.json is restored right after packing). The evidence file is written on failure too, with
`result: "failed"`.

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

## Releases

`.github/workflows/release.yml` runs on a version tag (`v1.2.3`). The version
comes from the tag: CI stamps it into `package.json` when packing and
publishing, so release by pushing a tag, with no version bump commit of
your own; after a successful publish, `bump` commits it to the default branch:

```bash
git tag v1.2.3 && git push origin v1.2.3
```

Every job checks out the tagged commit:

| Job       | Needs                    | Permissions                   | What it does                                                                                                                                                                                                                                                                |
| --------- | ------------------------ | ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `check`   | —                        | `contents: read`              | The CI workflow: both Redis lines with the fault suite, and the soak smoke on both                                                                                                                                                                                          |
| `smoke`   | —                        | `contents: read`, no token    | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` with `--expect-commit`, `--package-version` and `--evidence`. Clones and builds the pinned upstream from scratch, with no cache                                                                                  |
| `gate`    | `check`, `smoke`         | `contents: read`, no token    | Runs even after a failure. Publishes only when `check` and `smoke` both succeeded and the evidence names the tagged commit, a clean tree, the tag's version (packed and installed), a tarball digest and a nonempty run with no failure (`scripts/release-gate.mjs decide`) |
| `publish` | `check`, `smoke`, `gate` | `contents: read`, `id-token`  | Stamps the tag's version into `package.json`, rebuilds from a fresh checkout and publishes with npm provenance                                                                                                                                                              |
| `bump`    | `publish`                | `contents: write`, no secret  | Commits the tag's version to `package.json` on the default branch (`chore(release): v1.2.3`), unless it is already there                                                                                                                                                    |

A failed, cancelled, skipped or missing gate blocks publishing. No
validation job holds a write permission or a secret, and the jobs that run
upstream code keep no checkout token. `publish` consumes nothing the other
jobs produced: it rebuilds. The digest in the gate's summary is evidence of
the tarball the smoke job built and tested from the same commit, not a
claim that the published bytes are identical.

Test the gate decisions locally, without publishing:

```bash
pnpm exec vitest run test/release-gates.test.ts
NEEDS='{"check":{"result":"success"},"smoke":{"result":"skipped"}}' \
  node scripts/release-gate.mjs decide --require check,smoke \
  --evidence evidence.json --commit "$(git rev-parse HEAD)" --tag v0.1.0
```

Branch protection, and who may push a version tag, are repository settings
outside these files. Before raising production traffic on a release, also
follow the [rehearsal](docs/redis-recovery.md#before-raising-traffic) on the
candidate.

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
