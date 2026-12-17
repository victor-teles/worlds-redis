# Redis recovery

This runbook covers how to recover the Redis that a better-world-redis
deployment uses, and what each kind of recovery loses. The drill in
[`scripts/redis-recovery.mjs`](../scripts/redis-recovery.mjs) rehearses the
three recovery modes against disposable local Redis processes. The
[soak](#soak) in [`scripts/redis-soak.mjs`](../scripts/redis-soak.mjs) runs a
mixed workload through reconnects, worker deaths, a build change and memory
pressure, and accounts for every operation. The last sections cover
[capacity budgets](#capacity-budgets), the
[rehearsal before raising traffic](#before-raising-traffic),
[failure triage](#failure-triage) and how to
[pause or roll back](#pause-or-roll-back).

The World keeps all of its state in one Redis: runs, event logs, steps,
waits, hooks and their tokens, resume deduplication records, start-hook
admissions, rate keys, stream chunks, queue messages, leases, run gates,
parked messages, operation receipts and the queue auth key. A recovery
returns all of it to one point in that Redis's history. The World cannot
detect or repair a write that the recovered copy does not have.

## What each recovery keeps

| Recovery                                | Returns to                                                    | Acknowledged writes lost                                                   |
| --------------------------------------- | ------------------------------------------------------------- | -------------------------------------------------------------------------- |
| Restart of the same primary, AOF intact | Its last AOF write                                            | None with `appendfsync always`. Up to about one second with `everysec`     |
| Restore from a backup (RDB or AOF copy) | The backup point                                              | Every write after the backup point                                         |
| Promotion of a replica (failover)       | Whatever the replica had received when it stopped replicating | Every write the replica had not received. The amount is unknown in advance |

With `appendfsync always`, Redis syncs writes to the primary's disk before
acknowledging them. Replication proceeds independently. The
[Redis replication documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)
explains why writes can still be lost during failover after `WAIT`.
The command reports how many replicas acknowledged a connection's earlier
writes. A different replica may be promoted. The settings
`min-replicas-to-write` and `min-replicas-max-lag` can limit when a primary
accepts writes during lag. Neither guarantees that the replacement has
every acknowledged write.

## What a lost write does

A recovered copy that is missing a suffix of history can cause these
effects. The drill reproduces the first four.

- **Extra rate admissions.** A lost rate reservation lets another call take
  the same slot. Two calls under a one-per-minute key can both be admitted
  in the same minute.
- **Shorter run logs.** A worker that saw the lost events carries a fence
  count (`seqInBand`) that the recovered log does not have. The in-band
  fence refuses that worker's next write (`InBandSupersededError`) and the
  run replays from what Redis still has. The fence can only compare the
  history that Redis still has. It cannot restore what is missing.
- **Lost runs, hooks and stream chunks.** Runs created in the lost window do
  not exist. Hook tokens they claimed are free again, so another run can
  claim them. Streams end at an earlier chunk, and readers that saw later
  offsets read different data at those offsets after new writes.
- **Lost or repeated queue work.** Messages enqueued in the lost window do not
  exist. Messages acknowledged in the lost window come back and are
  delivered again. Leases in the recovered copy expire, and their messages
  are delivered again.
- **Lost deduplication.** Operation receipts, `resumeHook()` deduplication
  records and queue idempotency keys from the lost window are gone, so a
  retry in that window is not recognized as a repeat.
- **Changed queue auth key.** If the recovered copy has no
  `<prefix>:queue-auth-key`, the next process creates a new one. Deliveries
  signed with a cached old key are refused until the process rereads the
  key from Redis.

The application must assume that every step whose effect left the process
(an HTTP call, a payment, an email) can run again after a recovery:

- Make each external effect idempotent at its destination. For example,
  key a charge by merchant, order and charge number. Persist that business
  identity independently of Redis and reuse it on replay. Event IDs are
  slots within one run. Different runs can have the same slot, and a
  restored log can reuse a lost slot for a different event.
- If a quota must never be exceeded (a contract limit or a paid API), do not
  rely only on `experimental_rateLimit()` for it. Enforce it at an authority
  that does not fail together with this Redis, such as the provider's own
  limit or a strongly consistent store.

## Signals before and during an incident

[`world.health()`](operations.md#health-and-diagnostics) and the
diagnostics gauges show the Redis conditions that lead to this runbook.
They read `INFO` only; they never change a setting. Each check is
independent, and any field can be unknown.

| Signal                                                                | What it means                                                         | Action                                                                                                                      |
| --------------------------------------------------------------------- | --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `evictedSinceLastSample` above 0 (`redis.evicted_keys`)               | Redis deleted keys for memory: acknowledged writes are gone           | Treat as a [lost write](#what-a-lost-write-does). Set `noeviction`, add memory, then reconcile external effects             |
| `evictionPolicyStatus: 'unsafe'` (`redis.eviction_policy_unsafe` = 1) | The next memory peak evicts data instead of refusing writes           | Set `maxmemory-policy noeviction` before raising traffic                                                                    |
| `headroomBytes` falling, or `maxMemoryBytes: 0`                       | Writes will soon be refused; with `0`, Redis sets no limit of its own | Add memory or delete retained history. With `0`, watch the host or provider memory metric                                   |
| `persistenceFailing: true` (`redis.persistence_failing` = 1)          | The last RDB save or AOF write failed                                 | Fix the disk or permissions. Until then a restart returns to the last good save, and Redis may refuse writes                |
| `aofEnabled: false`                                                   | A restart loses everything since the last RDB save                    | Turn on AOF (see the README's operational requirements)                                                                     |
| `replicaLagSeconds` above the recovery point objective                | A failover now loses about that much acknowledged history             | Do not fail over on purpose until the lag is back to 0. During an outage, record the last lag seen in the timeline (step 1) |
| `role: 'replica'`, or `primaryLinkUp: false`                          | The World reached a replica: writes fail, or the replica is stale     | Point the World at the primary endpoint; check the provider's failover state                                                |
| `info: 'denied'` or `'unavailable'`                                   | No Redis-side signal from this user                                   | Read the provider's memory, eviction, persistence and replication-lag metrics instead                                       |
| `expiredLeases` and `oldestEligibleAgeMs` rising while workers run    | Consumers died or stall; work waits                                   | Check `live`, `pollStale` and `renewalStale` on each worker and restart those that fail liveness                            |

## Recovery objectives (owners fill in)

The World does not choose these. Record them before an incident, and review
them when the persistence settings or the provider change.

| Field                                                   | Value |
| ------------------------------------------------------- | ----- |
| Service owner and incident lead                         |       |
| Redis provider, topology and failover mode              |       |
| `appendonly` and `appendfsync` on primary and replicas  |       |
| Backup method, schedule, retention and storage location |       |
| Acceptable data loss (recovery point objective)         |       |
| Acceptable downtime (recovery time objective)           |       |
| External effects that need reconciliation, and owners   |       |
| Escalation contact for unresolved effects               |       |
| Date of the last drill and its measured loss and time   |       |

## Operator sequence

Keep a written timeline, with times in UTC, from step 1 onward.

1. **Fence the old writers and consumers.** Stop every process that uses the
   World with this Redis and key prefix: app servers, workers and any process
   that calls `start()`. Producers with `skipWorkers: true` count too. Make
   sure that the old primary cannot accept writes again. Keep it stopped, or
   block it at the network, and do not let it come back as a primary. Two
   writable copies make two different histories.
2. **Keep the evidence.** Before you change anything, copy the old primary's
   `appendonlydir` and `dump.rdb` if they are still readable. Also record the
   `INFO replication` output (`role`, `master_replid`, `master_repl_offset`)
   and `INFO persistence` output of every candidate, and the Redis logs.
   Store the copies read-only. Do not run `REPLICAOF` against an old primary
   before you copy its data: a resynchronization deletes its unreplicated
   writes.
3. **Select one authoritative copy.** Prefer, in this order:
   1. The old primary restarted from its own intact AOF.
   2. The candidate with the highest `master_repl_offset` for the same
      replication history.
   3. The newest verified backup.

   Compare offsets only within the same replication history. Record the
   byte gap or the time since the backup, then use application receipts
   to identify the missing operations. If the copies diverged, stop and
   escalate before choosing one.
4. **Verify the copy in isolation.** Load the copy into a separate instance
   that no application can reach.
   - Check the files with `redis-check-aof` or `redis-check-rdb`.
   - Start an RDB with `appendonly no`, then run `CONFIG SET appendonly yes`.
     Wait for `INFO persistence` to report `aof_enabled:1`,
     `aof_rewrite_in_progress:0` and `aof_last_bgrewrite_status:ok`.
     Verify that the restart configuration also enables AOF.
     Do not start an RDB with `appendonly yes`:
     Redis then looks only for AOF files and starts empty. Redis 7.0.15 and
     8.8.0 both did this in a local check.
   - Check for the expected `<prefix>:queue-auth-key` without logging it.
     Compare the sizes of `<prefix>:runs`, `<prefix>:runs:s:running`,
     `<prefix>:q:due` and `<prefix>:q:inflight` with the last known
     values. Redis removes empty sorted sets, so a missing index can
     mean there were no entries.
   - Check that `ZCARD <prefix>:q:parked` and `ZCARD <prefix>:q:drains`
     contain no surprises.
5. **Reconcile accepted IDs with external effects.** For the loss window, list
   what external systems accepted: payments, messages sent, provider-side
   rate usage and webhook receipts. Compare this list with the runs, events,
   hooks and step results that the copy has. Anything that happened
   externally but is missing from the copy may run again or need manual recovery. Decide for each
   effect whether to let it repeat, suppress it at the destination or
   compensate for it. Do not resubmit external effects automatically.
   Escalate unknown outcomes to the owner immediately. Keep affected
   consumers fenced until the owner resolves each outcome or confirms
   that replay is isolated or suppressed at the destination. This applies
   even to the first test worker, which can claim existing work on startup.
6. **Recover timers and subscriptions.** Leases that the copy holds expire
   after `visibilityTimeoutMs` and are redelivered. Delayed messages keep
   their due times. Each consuming process resubscribes to pub/sub by
   itself. The first `start()` runs the
   [recovery sweep](operations.md#recovery-of-lost-wakes), which wakes
   active runs that have work but no queued wake.
7. **Test with one worker.** After step 5 clears replay, start one
   consuming process for the expected
   build. Preserve strict routing for pinned deployments. Check for
   stranded jobs on each build before reopening. Watch for these signals:
   - deliveries and run progress;
   - `queue message parked`, `lease_lost` and `InBandSupersededError` in
     the logs;
   - `ZCARD <prefix>:q:due` falling to its normal level.

   Run one known workflow from start to finish.
8. **Reopen gradually.** Add workers and producers in stages. Keep the
   external-effect owners informed until the loss window is reconciled.
9. **Roll back if necessary.** If the chosen copy turns out to be wrong
   (missing keys, a refused auth key or widespread failures), fence it
   again and repeat from step 3 with the next copy that you kept. Never
   merge two copies key by key: each run's keys and the cross-run indexes
   must come from the same history.
10. **Verify outstanding escalations.** Keep suppression or isolation in
    place for unresolved effects. Record each owner's decision before
    closing the incident.

Afterwards, record the measured loss and downtime in the objectives table,
and run the drill again after any change to persistence, the schema or the
provider.

## The drill

```bash
pnpm build
node scripts/redis-recovery.mjs --scenario all
node scripts/redis-recovery.mjs --scenario restart      # or restore, promotion, teardown
node scripts/redis-recovery.mjs --scenario restore --inject-failure restore
```

The drill needs `redis-server` 7.0 or later on `PATH`. To select a
version, put that version's directory first in `PATH`. The drill uses the
built package in `dist/` through its public API.

The drill prints one JSON line per event. The output includes the commit
(and whether the tree was clean), a digest of `dist/`, versions, AOF
settings, replication offsets, IDs, timings and result categories. It never
includes payloads or credentials. The exit code is 0 only when every
selected scenario passed and no child process survived.

### Safety rules

- The drill only uses `redis-server` processes that it starts itself. Each
  one listens on `127.0.0.1` on a fresh port and uses its own temporary
  directory.
- No endpoint can be passed in: `--url` is refused. The drill removes every
  inherited `WORKFLOW_*`, `REDIS_*` and `PORT` variable and replaces the URL
  variables with a refused loopback address.
- Before every fault, the drill checks that the server on the port is its
  own child: `INFO server` `process_id` and `tcp_port`, plus `CONFIG GET dir`
  and `bind`. If any of these do not match, the drill stops without touching
  the server.
- The drill signals only its own children. It stops them and removes their
  directories on success, on failure and on SIGINT or SIGTERM. Each
  scenario reports the processes it stopped, any survivors, any port still
  open and whether its directory was removed. If the drill itself is killed
  with SIGKILL, it cannot clean up.

### Scenarios

| Scenario    | What it does                                                                                                                                                                                                                                                                                                                                                                                                     | Fails when                                                                                                                                                                                                                                |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `restart`   | Uses a primary with AOF `appendfsync always` and RDB saves off. Writes a spec 10 run with a waiting hook, a wait, a rate decision and a two-chunk binary stream. Records the queued creator's ID on the wait and schedules its timer. Kills a separate worker holding a lease. Kills the primary with SIGKILL and restarts it on the same AOF with a cold script cache. The World that wrote the data stays open | Any key under the prefix changes, an event ID or `seq`/`seqInBand` changes, or the hook, stream or rate reservation is lost (a second call must wait). Also when a message is not delivered exactly once, or a lease or timer fires early |
| `restore`   | Schedules a wait and verifies its creator, timer key and future due time across restore. Takes a consistent `BGSAVE`, copies the RDB and checks it with `redis-check-rdb`. Then writes a known suffix: a run, a rate admission on a new key, a hook, a stream chunk and close, and a message. Kills the primary and restores into a fresh instance with `appendonly no`, verifies the copy, then turns AOF on    | The restored state differs from the backup point, or the suffix is not exactly absent. Also when the key reserved at the backup point admits again, the lost suffix key does not admit again, or replay is wrong                          |
| `promotion` | Stale case: two runs replicated and confirmed by offset and `WAIT`. The replica is pointed at an owned listener that drops connections, so it keeps its data. A one-per-minute slot is reserved on the primary and confirmed absent on the replica. The primary is killed, the replica promoted, and a second call made. Control case: the same steps without the interruption                                   | A precondition is not shown: the replica not behind, or the slot present on it in the stale case. Also when the stale case does not admit the second call inside the minute, the old fence count is accepted, or the control case admits  |
| `teardown`  | Starts a Redis server and a worker, then throws on purpose                                                                                                                                                                                                                                                                                                                                                       | A process survives, the port still answers or the directory remains                                                                                                                                                                       |

`--inject-failure <scenario>` makes that scenario fail after its servers
have started. The run then exits with 1 after a full cleanup.

### Results

Local runs on macOS (arm64) with Node 24.14.0, on 2026-12-13. The drill ran
each scenario separately against an isolated build. The combined
`--scenario all` runs used the integrated build on both versions. All runs passed and
no child process survived. The timings are from the `--scenario all` runs.

| Measurement                                              | Redis 7.0.15                | Redis 8.8.0                 |
| -------------------------------------------------------- | --------------------------- | --------------------------- |
| Restart: SIGKILL to ready                                | 54 ms                       | 61 ms                       |
| Restart: keys compared, acknowledged writes lost         | 40 keys, 0 lost             | 40 keys, 0 lost             |
| Restart: cached scripts after restart                    | 0                           | 0                           |
| Restart: rate call after restart                         | waits (`rate_created`)      | waits (`rate_created`)      |
| Restart: leased message redelivered after lease expiry   | +15 ms                      | +15 ms                      |
| Restore: primary lost to copy loaded / to AOF on         | 65 ms / 228 ms              | 58 ms / 139 ms              |
| Restore: BGSAVE request to primary loss                  | 156 ms                      | 76 ms                       |
| Restore: writes lost                                     | 7 writes in 5 groups        | 7 writes in 5 groups        |
| Restore: extra admission on the lost key                 | yes, 282 ms after the first | yes, 180 ms after the first |
| Stale promotion: replica and primary offsets at the slot | 5461 and 6326               | 5461 and 6326               |
| Stale promotion: second admission after the first        | 17 ms (admitted)            | 10 ms (admitted)            |
| Stale promotion: events lost on the run, old fence count | 1, `InBandSupersededError`  | 1, `InBandSupersededError`  |
| Control promotion: second call                           | waits (`rate_created`)      | waits (`rate_created`)      |
| Primary killed to replica promoted                       | 6 ms                        | 1 ms                        |

The drill also passed in these checks:

- A run with `WORKFLOW_REDIS_URL`, `REDIS_URL`, `WORKFLOW_REDIS_KEY_PREFIX`,
  `PORT` and `WORKFLOW_LOCAL_BASE_URL` set. The drill removed all five
  variables and still passed. Nothing was listening on port 6379.
- A run with `--url`, which the drill refused with exit code 2.
- `--inject-failure` for `restart`, `restore` and `promotion`. Each run
  exited with 1, and the cleanup stopped every process, closed every port
  and removed every directory.
- A simulated replica spawn failure and a deliberately mismatched ledger.
  Both failed with clean teardown. The ledger report contained only a
  digest of the missing key.

### Limits of this evidence

- These are single-host loopback runs with fast local disks. Timings on
  real infrastructure are different and include detection, which the drill
  does not model. Promotion here is a manual `REPLICAOF NO ONE`, not
  Sentinel or a managed failover.
- The drill cuts the replica off with `REPLICAOF` to an owned listener.
  This shows that loss is possible when a replica is behind. It does not
  estimate how often a managed service promotes a replica that is behind.
- Only `appendfsync always` is tested. With `everysec`, an intact restart
  can lose up to about one second of writes.
- The restore copies an RDB from a live primary after `BGSAVE` completes.
  AOF-file backups, provider snapshots and point-in-time recovery need
  their own evidence.
- Managed-provider failover, and the recovery targets of a specific
  service, need separate operational drills.

## Soak

```bash
pnpm build
node scripts/redis-soak.mjs --profile smoke         # about 1.5 minutes
node scripts/redis-soak.mjs --profile long          # about 13 minutes
node scripts/redis-soak.mjs --profile long --seed 7 --duration 300
node scripts/redis-soak.mjs --profile smoke --inject-fault stream-digest
```

The soak follows the drill's [safety rules](#safety-rules): it starts its
own `redis-server` (7.0 or later, from `PATH`) on loopback with AOF
`everysec` and `maxmemory-policy noeviction`, refuses `--url`, removes
every inherited `WORKFLOW_*`, `REDIS_*` and `PORT` variable, and checks the
server's identity before every fault. All of its connections except one
observer go through an owned TCP proxy. It uses the built package in
`dist/`: the producer runs in the soak process and the consumers in forked
worker processes.

### Workload and faults

For the profile's duration, from a seeded generator, the producer:

- starts runs whose programs are `plain`, `step` (a background step),
  `sleep` (a 1–8 s wait, timer first), `hook` (resumed 0.3–3.3 s later
  with a `resumeId`), `slow` (an 800 ms first delivery that three more wakes
  arrive during) and, a few each, `sleeplong` (a one-hour wait) and
  `hookidle` (a hook nobody resumes);
- sends tasks (some slow), pairs of sends under one idempotency key, and
  extra wakes to active runs;
- writes a long-lived binary stream of 1–2,048-byte chunks.

Meanwhile it injects these faults:

| Fault       | What happens                                                                                                                                                                                                         |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Reconnect   | Every proxied connection is dropped (commands, pub/sub, workers). Replies in flight are lost                                                                                                                         |
| Worker kill | A slow task is sent, and the worker that is running it is killed with SIGKILL. A new worker of the same build starts                                                                                                 |
| Two builds  | Halfway, build B's workers start and build A's close (`close()` with a drain). Runs started on A, with their timers and hooks, finish on B                                                                           |
| Memory      | `maxmemory` is set just above the used memory. Ballast stream chunks are written until Redis refuses one, and more keep it at the limit for the hold time. Then the old limit returns and a probe task must complete |

The `long` profile also runs a replica of the primary and reports its lag
and offsets.

### Ledger and pass criteria

The soak keeps a ledger outside Redis, in its own memory and in
`ledger.jsonl`: every logical operation with its receipt (outcome and message
ID), every delivery each handler reports (message, delivery count, worker,
start, end and result) and every fault with its time. After the workload it
stops producing, closes the streams and drains for at most the profile's
drain window. Then it reads Redis directly and reconciles each operation:

| Class             | Meaning                                                                                                                                                  |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `complete`        | Delivered and answered, or the run completed, or the chunk is in its place                                                                               |
| `covered`         | A wake that no delivery carried, folded by the run gate into a re-run of its run, which completed; or a send with an unknown outcome whose run completed |
| `outstanding`     | A `sleeplong` run and its timer, due in the future; a `hookidle` run whose hook exists and was not resumed                                               |
| `parked-expected` | A message parked on purpose. The soak parks nothing on purpose, so any parking fails                                                                     |
| `refused`         | A definite refusal (Redis `OOM`) that left no trace: not delivered, not stored                                                                           |
| `not-accepted`    | An unknown outcome that the handler ledger and Redis both show was never stored, once the queue settled                                                  |

A repeated delivery of one message must be explained: the previous delivery
failed or asked to run later, its worker was killed or closed, the run
gate re-ran it on the same worker, or a reconnect, a kill or memory pressure
happened within 5 seconds of its completion, so its acknowledgement could
be lost. Missing history is explained only by a recorded promotion or
restore fault whose loss window covers the operation; the soak records
none, so here missing history always fails.

The run passes only when every check in the report holds:

- every operation is in a class above, with no failure (`ledgerAccounted`);
- the queue settled within the drain window: nothing in flight, nothing
  overdue, no future message other than the `sleeplong` timers, no run
  still open (`drained`), no other message left (`noLeakedMessages`), no
  gate or drain left (`noGatesLeft`), nothing parked (`noParked`);
- no eviction, and `noeviction` throughout;
- each fault happened and had an effect: at least one reconnect; a worker
  killed while running a delivery that another worker then completed; at
  least one coalesced wake; runs and timers from build A finished on build
  B; a refusal under memory pressure; a probe that completed after the
  pressure, with every worker ready;
- every program completed at least once, the producer finished, the
  replica caught up (`long`), and every owned process, port and directory
  is gone.

`--inject-fault unknown-outcome`, `stream-digest` or `lost-delivery`
damages the ledger after the run (an operation without an outcome, a wrong
chunk digest, a deleted delivery) to show that the checks fail; the exit
code is then 1.

The report, `report.json` next to `ledger.jsonl` (in a new temporary
directory, or `--out`), holds the commit and whether the tree was clean, a
digest of `dist/`, the package version, Node.js, the Redis version, the
profile, seed and settings, durations, the ledger totals and the signals
below. It never holds payloads, error text or credentials.

| Signal                                                          | Source                                                |
| --------------------------------------------------------------- | ----------------------------------------------------- |
| Accepted operations and completed runs per second               | The ledger                                            |
| Run latency p50/p95/p99 (`plain` and `step`)                    | Start to the `run_completed` write                    |
| Producer call latency p50/p99                                   | `run_created` and task sends                          |
| Oldest eligible age, in flight, expired leases                  | `world.health().queue`, sampled every second          |
| Memory first, peak and last; evictions; replica lag             | `world.health().redis`                                |
| Script time per script (calls, mean, max)                       | The diagnostics sink of the producer and every worker |
| Lease losses, retries, re-runs, recovered runs, parks by reason | Diagnostics counters and `listParkedMessages()`       |

### Results

Local runs on 2026-12-15: macOS arm64, Node.js 24.14.0, Redis built from
source, a working tree with uncommitted changes. Hosted runs are not
recorded here.

| Run                 | Redis  | Seed  | Workload / drain | Operations (accepted) | Complete | Covered | Outstanding | Refused | Failures | Result |
| ------------------- | ------ | ----- | ---------------- | --------------------- | -------- | ------- | ----------- | ------- | -------- | ------ |
| `smoke`             | 7.0.15 | 15001 | 25.1 s / 6.4 s   | 1,144 (1,067)         | 1,008    | 53      | 6           | 77      | 0        | Passed |
| `smoke`             | 8.2.3  | 15001 | 25.1 s / 7.2 s   | 1,161 (1,104)         | 1,041    | 57      | 6           | 57      | 0        | Passed |
| `long` with replica | 7.0.15 | 15002 | 600 s / 6.1 s    | 39,463 (38,952)       | 37,054   | 1,883   | 15          | 511     | 0        | Passed |
| `long` with replica | 8.2.3  | 15002 | 600 s / 5.9 s    | 39,623 (39,089)       | 37,365   | 1,709   | 15          | 534     | 0        | Passed |

"Outstanding" is the idle hooks and long sleeps, which are meant to stay
open. "Refused" is operations that Redis refused under memory pressure;
each refusal was checked to have left nothing behind.

In the `long` run on 7.0.15: 29 connection drops, 39 worker kills (37 with
a delivery in hand, 66 redeliveries after a kill), 1,875 wakes coalesced,
14 runs spanning the build switch, 551 refused attempts, and a probe task
accepted 5 ms after pressure was lifted. Run latency was p50/p95/p99 =
6/14/96 ms, the oldest eligible message was at most 1.1 s old, memory grew
from 3.1 MB to 39.8 MB, nothing was evicted, the replica lagged at most 1 s
and ended at the primary's offset, and all 47 child processes were gone at
the end. The 8.2.3 run was close: p50/p95/p99 = 7/15/117 ms, oldest
eligible 0.5 s, memory 2.7 MB to 36.9 MB.

With `--inject-fault` (smoke, 15 s, 8.2.3), each run failed with exit
code 1 and one ledger failure: `unknown-outcome` gave `outcome-missing`,
`stream-digest` gave `corrupted`, `lost-delivery` gave `lost`. The drill
(`--scenario all`) passed on 7.0.15 and 8.2.3; in `promotion`, the stale
replica admitted a second rate call 10 ms after the first.

### Limits of the soak

- One host, loopback, fast disk. Throughput and latency are this machine's,
  not a capacity figure for production.
- The soak never restarts, restores or promotes Redis: the drill above
  covers those, and the reconciliation would fail missing history. The
  `promotion` drill shows the demonstrated limit: a stale replica, once
  promoted, has lost a rate reservation and admits a second call inside the
  minute.
- Memory pressure is reached by lowering `maxmemory` on a small instance,
  not by filling a production-sized one, and it is held for seconds.
- Deliberate parking (256 attempts with backoff) does not fit in a bounded
  run; `test/queue-parked.test.ts` covers it. Any parking in the soak fails.
- The workload drives the World directly, as the runtime would, with
  synthetic programs. The packed SDK smoke and the end-to-end suite cover
  the real runtime.

## Scheduled and release evidence

| Where                               | When                                 | What                                                                                                                                                                            |
| ----------------------------------- | ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `.github/workflows/ci.yml`          | Every pull request, push and release | Unit and conformance suites with the fault suite required, and the soak `smoke` profile, on Redis 7.0.15 and 8.2.3                                                              |
| `.github/workflows/release.yml`     | A version tag                        | The CI workflow and the packed SDK smoke on the tagged commit; see the README's "Releases"                                                                                      |
| `.github/workflows/reliability.yml` | Nightly, and by hand                 | The soak `long` profile and every drill, on both Redis lines. By hand: the profile (`long`, `smoke`, `none`), the drills (a list, `all` or `none`), the Redis line and the seed |

Each run uploads its sanitized reports as artifacts. A result covers the
commit it ran on only. A nightly result from another commit is not
evidence for a release.

## Capacity budgets

The soak and the drills check correctness; they do not size production.
Set budgets from a baseline measured on infrastructure like production's,
then alert on the difference:

1. Run the candidate against a staging Redis with production's settings
   (provider, size, persistence, replication) and a workload shaped like
   production's peak: the same mix of runs, steps, sleeps, hooks and stream
   volume, from the same number of processes. Record over at least one
   hour: run latency p50 and p99, `oldestEligibleAgeMs`, `inflight`,
   `expiredLeases`, used memory per active run and per retained run, the
   `redis.script_time` maximum per script, replica lag and Redis CPU.
2. Derive each budget from the baseline with headroom you choose, and
   record both. For example: production peak at most half of the rate the
   baseline sustained with p99 inside target; `oldestEligibleAgeMs` alert at
   5× its baseline peak; memory alert when headroom falls below 20 % of
   `maxmemory`, or below one day of measured growth; replica lag alert at
   the recovery point objective.
3. Rerun the baseline when the workload, the Redis settings or provider,
   or the client versions change, and after any change to this package's
   scripts.

| Budget                                      | Baseline | Limit | Measured on (date, commit, Redis) |
| ------------------------------------------- | -------- | ----- | --------------------------------- |
| Sustained accepted operations per second    |          |       |                                   |
| Run latency p99                             |          |       |                                   |
| `oldestEligibleAgeMs` peak                  |          |       |                                   |
| Memory per retained run, and growth per day |          |       |                                   |
| `redis.script_time` max (slowest script)    |          |       |                                   |
| Replica lag peak                            |          |       |                                   |

## Before raising traffic

Before a release takes more traffic than the last one carried (a new
region, a bigger tenant, a lower `workerConcurrency`, a new Redis plan),
rehearse on the exact candidate commit:

1. The release workflow passed on the tag: `check`, `smoke` and `gate`
   green, and the gate summary names the commit and the tested tarball's
   digest.
2. `reliability.yml` passed by hand on the candidate commit: the `long`
   soak and every drill, on the Redis line production runs.
3. The capacity baseline above ran on the candidate at the new peak, and
   every budget holds.
4. The [recovery objectives](#recovery-objectives-owners-fill-in) are
   current, and a managed failover on the production provider has been
   drilled separately (this repository cannot).
5. The pause and rollback steps below are written down for this release,
   with the previous version and build named.

Record the run links and results with the release. Skip none of these on
the grounds that a nightly passed.

## Failure triage

| What failed                                                                          | Likely meaning                                                                        | First action                                                                                                       |
| ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `release gate`: a required job                                                       | A Redis leg, the fault suite, the soak smoke or the packed SDK lane failed            | Open that job. Do not rerun until green blindly: read the failing test or report first                             |
| `release gate`: evidence commit, version or empty                                    | The smoke tested another commit or version, a dirty tree, or no tests                 | Fix the tag or the package version; check the smoke job's `summary.txt`                                            |
| Soak `ledgerAccounted`: `lost`                                                       | An accepted operation is in neither the handler ledger nor Redis                      | Treat as a data-loss bug. Keep the report and ledger; reproduce with the same profile and seed                     |
| Soak `ledgerAccounted`: `multiply-accounted`                                         | A message completed twice with no fault near it, or one operation became two messages | A delivery or deduplication bug: compare the deliveries' workers, counts and times in `ledger.jsonl`               |
| Soak `ledgerAccounted`: `stalled`, `stalled-run`                                     | Work is still due or a run did not finish within the drain                            | Check `queue.retries`, `recovery.recovered` and worker warnings; a lost wake that recovery did not repair is a bug |
| Soak `ledgerAccounted`: stream reasons                                               | A chunk is lost, reordered, corrupted, extra, or the stream did not close             | A stream append or receipt bug; the report lists the chunk positions                                               |
| Soak `noEvictions` or `noevictionPolicy`                                             | Redis evicted keys or ran another policy                                              | The soak's own server: a soak bug. In production: page, see [signals](#signals-before-and-during-an-incident)      |
| Soak `recoveredAfterPressure`                                                        | Work did not resume within the bound after memory came back                           | Check whether workers reported ready; look for a claim loop that stopped                                           |
| Soak coverage checks (`churn`, `gateCoalescing`, `buildsSpanned`, `pressureReached`) | A fault did not happen or had no effect: the run proved less than it claims           | Not a product failure by itself. Fix the soak's schedule; do not count the run as evidence                         |
| A drill scenario                                                                     | See [the drill's results](#results) for what each checks                              | Rerun that scenario alone to confirm; compare with the last passing report                                         |
| Any `cleanup` or `cleanedUp`                                                         | An owned process, port or directory survived                                          | Find and stop the process by the reported pid; fix the script                                                      |

## Pause or roll back

To stop the damage first and decide later:

1. **Pause intake.** Stop starting new runs (feature flag, or scale the
   producers that call `start()` to zero). Consumers keep draining what is
   queued; `health().queue` shows the backlog falling.
2. **Pause consumers** only when deliveries themselves cause harm: stop the
   worker processes (`close()` lets deliveries finish for `drainTimeoutMs`,
   0 by default, then gives the rest back). Messages stay in Redis, delayed
   ones keep their due times, and nothing is lost while no consumer runs.
3. **Roll back the app build** by the rules in the README's "Deployments".
   Under shared routing, every consumer must run one replay-compatible
   build. Under strict routing, keep a worker for every build with active
   runs. Do not downgrade consumers past a change the README marks as
   needing all consumers upgraded together without its downgrade steps
   (parked messages, gates).
4. **Roll back the package** by pinning the previous version in the app and
   redeploying. On npm, move the dist-tag back
   (`npm dist-tag add better-world-redis@<previous> latest`) and deprecate the
   bad version (`npm deprecate better-world-redis@<bad> "<reason>"`). Do not
   unpublish.
5. **Roll back Redis** only by the [operator sequence](#operator-sequence)
   above: never two writable copies, and reconcile external effects first.

Resume in the reverse order: Redis, then one consumer of the chosen build,
then producers, watching `ready`, `oldestEligibleAgeMs` and `parked`.
