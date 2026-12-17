# Redis World reference

New runs use spec 10 by default. This includes the single-orchestrator
protocol and in-band fence from spec 9, plus `experimental_rateLimit()`.
Set `WORKFLOW_SPEC_VERSION` to `9` or `8` to create runs at an earlier spec.

## Configuration

The package exports `createWorld` as both a named export for the Workflow
CLI and the default export. Options passed to `createWorld()` override
environment variables, which override the defaults.

| Environment variable                        | Option                        | Default                  | Purpose                                                                                                              |
| ------------------------------------------- | ----------------------------- | ------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| `WORKFLOW_REDIS_URL`, then `REDIS_URL`      | `url`                         | `redis://localhost:6379` | Connection URL (`rediss://` for TLS)                                                                                 |
| —                                           | `redis`                       | —                        | A caller-owned `ioredis` client. See [connection policy](operations.md#lost-redis-replies)                           |
| `WORKFLOW_REDIS_KEY_PREFIX`                 | `keyPrefix`                   | `workflow`               | Namespace of every key. Two Worlds with different prefixes share nothing                                             |
| `WORKFLOW_REDIS_WORKER_CONCURRENCY`         | `workerConcurrency`           | `50`                     | Queue deliveries in flight per process                                                                               |
| `WORKFLOW_REDIS_POLL_INTERVAL_MS`           | `pollIntervalMs`              | `500`                    | Fallback poll for due messages (pub/sub wakes consumers first)                                                       |
| `WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS`      | `visibilityTimeoutMs`         | `30000`                  | Delivery lease; renewed every third of it while a delivery runs                                                      |
| `WORKFLOW_REDIS_DELIVERY_TIMEOUT_MS`        | `deliveryTimeoutMs`           | `0` (none)               | Longest wait for one delivery's answer. See [delivery failures](operations.md#delivery-failures-and-parked-messages) |
| `WORKFLOW_REDIS_DRAIN_TIMEOUT_MS`           | `drainTimeoutMs`              | `0` (cancel at once)     | How long `close()` lets active deliveries finish. See [shutdown](operations.md#shutdown-draining-and-lost-leases)    |
| `WORKFLOW_REDIS_SKIP_WORKERS`               | `skipWorkers`                 | off                      | `1`: this process never consumes queue messages                                                                      |
| `WORKFLOW_REDIS_DEPLOYMENT_ID`              | `deploymentId`                | `redis`                  | What `getDeploymentId()` returns. Recorded on each run and queued message                                            |
| `WORKFLOW_REDIS_DEPLOYMENT_ROUTING`         | `deploymentRouting`           | `shared`                 | `strict`: workers claim only their own deployment's messages. See [deployments](operations.md#deployments)           |
| `WORKFLOW_REDIS_RECOVERY_INTERVAL_MS`       | `recoveryIntervalMs`          | `60000`                  | Period of the background recovery sweep; `0` turns it off. See [recovery](operations.md#recovery-of-lost-wakes)      |
| `WORKFLOW_REDIS_RECOVERY_GRACE_MS`          | `recoveryGraceMs`             | `15000`                  | How old uncovered work must be before a sweep wakes its run                                                          |
| `WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS`   | `retention.deleteDataAfterMs` | off                      | Delete a finished run's payloads this long after it finished. See [deletion settings](data.md#deletion-settings)     |
| `WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS`       | `retention.deleteRunAfterMs`  | off                      | Delete a finished run whole this long after it finished. See [deletion settings](data.md#deletion-settings)          |
| —                                           | `diagnostics`                 | off                      | Opt-in signal sink and health sampling. See [health and diagnostics](operations.md#health-and-diagnostics)           |
| `WORKFLOW_REDIS_ENCRYPTION_SCHEDULE`        | `encryption.schedule`         | off                      | Run encryption key schedule (JSON). See [run encryption](data.md#run-encryption)                                     |
| `WORKFLOW_REDIS_ENCRYPTION_SCHEDULE_SHA256` | `encryption.scheduleSha256`   | —                        | The schedule's pinned digest                                                                                         |
| `WORKFLOW_REDIS_ENCRYPTION_KEYS`            | `encryption.keys`             | —                        | Secret ring (JSON: version id → base64). Server-side secret store only                                               |
| `WORKFLOW_LOCAL_BASE_URL`, `PORT`           | —                             | —                        | Where the queue delivers: `WORKFLOW_LOCAL_BASE_URL`, else `http://localhost:$PORT`                                   |
| `WORKFLOW_SPEC_VERSION`                     | —                             | `10`                     | `9` or `8` to create runs at that spec version                                                                       |
| `WORKFLOW_QUEUE_NAMESPACE`                  | —                             | —                        | Read through `@workflow/world`, as the first-party Worlds do                                                         |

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
([parked messages](operations.md#delivery-failures-and-parked-messages)),
`runMaintenance()` ([maintenance](data.md#hook-retention-and-maintenance)), and a
third `{ responses }` argument to `registerHandler` and `registerRoute`.

Zero retention (`$retention: '0'`) and `runs.deleteDataMany` are
supported; see [data retention](data.md#data-retention-and-pruning). The SDK has
no capability flag for them.

Run encryption keys (`getEncryptionKeyForRun`) are opt-in; see
[run encryption](data.md#run-encryption).

Not implemented: `queueBatch`, `invoke`, `experimental_hold`,
`events.subscribe`, `cancelMany`, analytics. Without `queueBatch` the SDK
publishes a fan-out as concurrent `queue` calls, and without
`events.subscribe` a waiting orchestrator suspends and the queue wakes its
run; see [performance](performance.md#performance) for why both stay that way.
