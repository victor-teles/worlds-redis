# Redis recovery

This runbook covers how to recover the Redis that a better-world-redis
deployment uses, and what each kind of recovery loses. The drill in
[`scripts/redis-recovery.mjs`](../scripts/redis-recovery.mjs) rehearses the
three recovery modes against disposable local Redis processes.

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
   [recovery sweep](../README.md#recovery-of-lost-wakes), which wakes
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

The drill prints one JSON line per event. The output includes versions, AOF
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
