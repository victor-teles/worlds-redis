# Running the Redis World

- [Operational requirements](#operational-requirements)
- [Queue polling and upgrades](#queue-polling-and-upgrades)
- [Deployments](#deployments)
- [Recovery of lost wakes](#recovery-of-lost-wakes)
- [Run gates and pending wakes](#run-gates-and-pending-wakes)
- [Delivery failures and parked messages](#delivery-failures-and-parked-messages)
- [Lost Redis replies](#lost-redis-replies)
- [Shutdown, draining and lost leases](#shutdown-draining-and-lost-leases)
- [Health and diagnostics](#health-and-diagnostics)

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
  failure. See [Redis recovery](redis-recovery.md) for the restart,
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

## Queue polling and upgrades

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

## Deployments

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

1. Follow the [event writer upgrade](data.md#hook-retention-and-maintenance)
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

## Recovery of lost wakes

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

## Run gates and pending wakes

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
must follow the [maintenance upgrade](data.md#hook-retention-and-maintenance).
A new worker can recover a count-only gate left by an old worker using
only the run identity, spec version and any saved resume metadata.

Old workers cannot preserve the new pending messages. Before downgrading,
pause producers and let the new workers finish all gate transfers. Check that
`ZCARD <prefix>:q:drains` is zero and use `SCAN` with
`MATCH <prefix>:q:gate:*` to confirm no gate or waiting list remains
before switching consumers.

## Delivery failures and parked messages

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
can keep sending. Upgrade [event writers](data.md#hook-retention-and-maintenance)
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

## Lost Redis replies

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

## Shutdown, draining and lost leases

The library installs no signal handlers. Call `world.close()` from your
host's shutdown hook, for example on `SIGTERM`. Repeated and concurrent
calls share one shutdown.

1. `close()` first stops claiming, the recovery sweep and
   [maintenance](data.md#hook-retention-and-maintenance), all at once. Polls,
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

## Health and diagnostics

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

### Diagnostics sink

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

| Condition (example threshold)                                              | First action                                                                                                 |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `live` false                                                               | Restart the process; if it recurs, look for a blocked event loop                                             |
| `ready` false on a consumer for 1 min                                      | Read `flags`: `noTarget` (base URL, handlers), `pollStale`, `renewalStale`, `disconnected`                   |
| `oldestEligibleAgeMs` above 10 s for 5 min (about 5× the burst peak)       | Add consumers or raise `workerConcurrency`; check that consumers are `ready`                                 |
| `expiredLeases` above 0 for longer than `visibilityTimeoutMs`              | A consumer died or stalls: check `live` on each worker                                                       |
| `queue.lease_losses` above 0 per hour                                      | A delivery or event loop stalls past the lease: raise `visibilityTimeoutMs` or find the stall                |
| `parked` above 0                                                           | Fix the target, then [redrive](#delivery-failures-and-parked-messages)                                       |
| `queue.target_pauses` above 0                                              | The target refuses or fails: check its queue auth key and key prefix, or its errors                          |
| Any maintenance lag above 10 min                                           | No consumer runs maintenance: start one, or call `runMaintenance()`                                          |
| `evictedSinceLastSample` above 0, `persistenceFailing`, or `unsafe` policy | Page: data is lost or at risk. See [Redis recovery](redis-recovery.md#signals-before-and-during-an-incident) |
| `headroomBytes` below 20 % of `maxMemoryBytes`                             | Add memory or prune retained history                                                                         |
| `replicaLagSeconds` above the recovery point objective                     | Hold planned failovers until it recovers                                                                     |
| `abs(clockSkewMs)` above 1 s                                               | Fix NTP: retention and rate decisions use each process's clock                                               |
| `diagnostics.dropped` or `diagnostics.sink_failures` above 0               | Fix the sink: it throws, or blocks for longer than a flush                                                   |
