# Implementation plans

**Start with [002 · Prevent duplicate writes after lost replies](002-reconnect-safety.md).** A committed enqueue ran twice with the same ID and delivery count in the audit. The same fault duplicated stream bytes. Resolve that ambiguity before relying on the queue for irreversible effects.

Factory added plans 002–018 on 2026-12-13 against `f499bcf`. Plan 001 is the completed original implementation. The new rows describe proposed work. Each file includes the reproduction, affected files, constraints, checks and stop conditions an executor needs. The ignored local audit directory is optional.

## Execution order and status

| Plan | Outcome | Priority | Effort | Depends on | Status |
| --- | --- | --- | --- | --- | --- |
| [001](001-redis-world.md) | Ship the Workflow SDK v5 Redis World with default spec 10 and upstream E2E coverage | P1 | L | — | DONE (2026-12-06, local gates and upstream E2E) |
| [002](002-reconnect-safety.md) | Prevent duplicate writes when Redis replies are lost | P0 | L | 001 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 368 passed and 21 skipped each, 12/12 compiled-package probes) |
| [003](003-consumer-progress.md) | Keep consumers polling and serve every eligible queue prefix | P0 | M | 002 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 382 passed and 21 skipped each, compiled legacy recovery behind 10,000 messages and 5 idle claims in 5 intervals) |
| [004](004-pending-wakes.md) | Preserve pending wakes and bound gate cleanup | P0 | M | 003 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 391 passed and 21 skipped each, compiled wake recovery during a 60-second retry and one successor from 10,000 waiters) |
| [005](005-delivery-recovery.md) | Validate delivery responses and recover exhausted messages | P0 | L | 004 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 441 passed and 21 skipped each after review, isolated packed Next.js Turbopack prod on Redis 7.0.15 at SDK 5382eb3 passed 213 and skipped 3) |
| [006](006-worker-drain.md) | Drain active deliveries and stop work on lost leases | P1 | M | 005 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 441 passed and 21 skipped each after review, including crash, delayed renewal and deadline regressions) |
| [007](007-redis-ci.md) | Make worker contention deterministic and test Redis 7.0 and 8.x on every PR | P1 | S | 006 | DONE (2026-12-13, local Redis 7.0.15 and 8.2.3, 25 contention runs each plus 20 each after review, 441 passed and 21 skipped each, actionlint passed, hosted CI pending) |
| [008](008-deployment-recovery.md) | Route pinned runs to their build and recover only runnable work | P1 | L | 005, 006 | DONE (2026-12-13, Redis 7.0.15 and 8.2.3, 488 passed and 21 skipped each after review. Packed Next.js Turbopack prod on Redis 7.0.15 at SDK 5382eb3 passed 213 and skipped 3) |
| [009](009-redis-disaster-recovery.md) | Correct failover guarantees and rehearse Redis recovery | P1 | M | 001 | DONE (2026-12-13, Redis 7.0.15 and 8.8.0 local restart, restore, stale and healthy promotion, and teardown drills passed. Stale promotion admitted twice in 10–17 ms) |
| [010](010-bounded-maintenance.md) | Bound hook expiry, listing and terminal cleanup work | P1 | L | 001 | DONE (2026-12-13, Redis 7.0.15 and 8.2.3, 488 passed and 21 skipped each. Reclaimed 10,000 expired hooks. The 10,000-wait and 10,000-hook finish took under 2 ms locally) |
| [011](011-stream-ownership.md) | Make run-scoped stream access safe without breaking global names | P1 | M | 002 | DONE (2026-12-14, local Redis 7.0.15 and 8.2.3, 573 passed and 21 skipped each with three test workers after Fable review and re-check; packed Next.js Turbopack prod on Redis 7 at SDK 5382eb3 passed 213 and skipped 3; Codex review unavailable (usage limit)) |
| [012](012-payload-retention.md) | Honor zero retention and provide resumable payload pruning | P1 | L | 008, 010, 011 | DONE (2026-12-14, local Redis 7.0.15 and 8.2.3, 573 passed and 21 skipped each with three test workers after Fable review and re-check; packed Next.js Turbopack prod on Redis 7 at SDK 5382eb3 passed 213 and skipped 3; Codex review unavailable (usage limit). Runs from the released build that wrote a stream prune only after the operator resolves that stream; a default-retention reader can hand out one batch fetched before deletion) |
| [013](013-run-encryption.md) | Add opt-in SDK run encryption with safe key rotation | P1 | M | 012 | IN PROGRESS (2026-12-14, built and reviewed, same suites and E2E green. Owner decision pending: keep rejecting incompatible processes operationally as step 3 says, or enforce it with a schedule marker under the prefix. Until then a process without the settings fails encrypted runs or stores plaintext) |
| [014](014-operational-signals.md) | Expose worker health, queue lag and Redis pressure safely | P1 | M | 008, 009, 010, 012 | DONE (2026-12-15, local Redis 7.0.15 and 8.2.3, 639 passed and 21 skipped each with three test workers. `world.health()` and an opt-in diagnostics sink; Redis commands per run unchanged with the sink on, timing differences within run-to-run spread. Replica lag, restricted ACLs and evictions checked with fixtures only; hosted CI pending) |
| [015](015-release-evidence.md) | Require release checks and schedule Redis recovery drills | P1 | L | 007, 008, 009, 012, 013, 014 | DONE (2026-12-15, local only. Same suites green; gate fixtures and actionlint 1.7.12 passed; soak smoke and 10-minute long profile passed on Redis 7.0.15 and 8.2.3 with 0 ledger failures; recovery drills passed on both; packed Next.js Turbopack prod at SDK 5382eb3 passed 213 and skipped 3. No hosted workflow has run: the release, CI soak and reliability workflows, and branch protection, are unverified on GitHub. Adds `scripts/release-gate.mjs` outside the plan's file list) |
| [016](016-queue-batching.md) | Batch queue sends with ordered per-message results | P2 | M | 015 | REJECTED (2026-12-15, `queueBatch` built, measured and withheld; the single-send path is unchanged. Publishing alone was 16% and 25% faster for 16 and 64 messages, but an interleaved end-to-end comparison at SDK defaults on local Redis 7.0.15 and 8.2.3 did not show a gain: a 64-step fan-out run completed about 1 ms sooner out of 47 ms over 400 paired runs per mode, no more than the same two servers differed on a one-step run that sends no batch, and throughput over 20 blocks of 200 runs did not change measurably. The benchmark stays behind `BENCH_FANOUT_SERVER=1`) |
| [017](017-event-batching.md) | Commit fenced event batches and qualify batched rate decisions | P2 | L | 015 | DONE (2026-12-16, local Redis 7.0.15 and 8.2.3, 672 passed and 21 skipped each with three test workers; packed SDK E2E 213 passed and 3 skipped. `events.createBatch` ships: one script per batch, the fence checked once, each item through its single write's handler. Interleaved end-to-end comparison at SDK defaults, 8 fresh server pairs per version: a 64-step fan-out run completed 11% to 12% sooner, ten sequential steps 8%, three fan-outs of five 5%; runs with no step or one step unchanged; no throughput regression. `rateEventsInBatch` stays undeclared and rate events are refused in a batch. One lease-renewal test with a 300 ms visibility timeout failed once under full-suite load on 8.2.3 and passed on rerun; its code is unchanged. Hosted CI pending) |
| [018](018-live-events.md) | Deliver ordered live events with a reliable polling fallback | P2 | M | 015 | REJECTED (2026-12-16, `events.subscribe` built, measured and withheld; the source is unchanged. Interleaved end-to-end comparison at SDK and World defaults on local Redis 7.0.15 and 8.2.3, 8 fresh server pairs per version: one run at a time, three fan-outs of five completed 7% to 8% sooner and ten sequential steps 3% to 8%, but a 64-step fan-out was 6% to 7% slower and a one-step run 4% to 6% slower. Under 200 concurrent runs throughput fell from about 64 to 2 runs per second (three fan-outs of five) and from 23 to 8 (64-step fan-out), because a subscribed orchestrator keeps its queue slot while it waits; with 500 worker slots the same build was faster than without the feed. Redis commands per run rose by a quarter to almost four times. The 8.2.3 throughput pass was stopped by a time limit after 3 of 4 pairs and not rerun. The benchmark stays behind `BENCH_AB_METHOD=subscribe`) |

Use TODO, IN PROGRESS, DONE, BLOCKED or REJECTED. Include a reason for blocked or rejected work. Update only the relevant status row after reviewing the plan and recording actual evidence. Reconcile prerequisite edits before changing shared Lua, configuration or test helpers.

## Dependency notes

- **P0 · Delivery correctness (002–005).** Resolve ambiguous writes before adding more queue state. Use the same eligible indexes for gate release, then preserve pending wakes when parking failed messages. These four regressions block the recommendation to use unattended side-effecting workflows.
- **P1 · Worker lifecycle and PR coverage (006–007).** Drain with the new settlement paths and exercise real process death. Run these regressions on Redis 7.0 and 8.x on every PR. Each earlier plan adds its own regression tests immediately.
- **P1 · Rollout and disaster recovery (008–009).** Deployment routing needs the parked and draining states. The failover correction and drills in 009 can start now. **009 supersedes the rate guarantee in 001.** Losing an acknowledged reservation during promotion can allow an extra admission.
- **P1 · Data handling (010–013).** Bounded maintenance can start now. Stream ownership follows replay-safe writes. Use those checks and the deployment-aware queue inventory to expire every payload copy. Verify encryption and rotation against the resulting lifecycle.
- **P1 · Operations and releases (014–015).** Instrument the final worker states and cleanup paths. Combine diagnostics, the two-version CI matrix, recovery drills and packed SDK smoke tests before qualifying a candidate.
- **P2 · Optional SDK optimizations (016–018).** Evaluate each independently after 015. Require repeatable benefit and full conformance before exposing the method. A rejected optimization need not block another. If event batches exist, cover them in the live feed.

## What qualifies a candidate

1. **Every pull request** runs the Redis 7.0 and 8.x matrix with the targeted regression suite, full spec 8–10 checks and deterministic two-worker contention. Keep the existing upstream E2E lanes.
2. **Before publishing** require the same revision to pass the fault suite, cold restart, rolling deployment and packed-package SDK checks. A failed, skipped or cancelled required job blocks publishing.
3. **Nightly and before raising traffic** reconcile accepted IDs and chunk digests through sustained load, memory pressure, AOF restart, restore and deliberate replication lag. Record oldest eligible age, lease losses, retries, parked work, script latency, evictions and replication lag. Account for every discrepancy.
4. **For each deployment** set workload-specific budgets for latency, acceptable data loss and recovery time. Confirm provider failover and restore behavior with the service owner. Local synthetic probes cannot establish these guarantees.

## Baseline evidence

- The audit used Node 24.14.0, ioredis 6.1.1, Workflow 5.9.0 and `@workflow/world` 5.4.2. Local suites reported 342 passes and 21 Local-only skips on each of Redis 7.0.15 and 8.2.3. Those results predate these plans.
- The [upstream E2E run](https://github.com/victor-teles/worlds-redis/actions/runs/47972651051) passed 27 test jobs. A separate [CI job](https://github.com/victor-teles/worlds-redis/actions/runs/47972650958/job/147162308949) failed a worker participation assertion. Eight isolated local reruns passed. The cause remains unconfirmed.
- Use the [pinned SDK source](https://github.com/vercel/workflow/tree/5382eb33794c83aafd5fb1131aa88558b7167cf1/packages/world/src) for protocol details, the [Postgres World](https://workflow-sdk.dev/worlds/postgres) for self-hosted operations and the [Vercel World](https://workflow-sdk.dev/worlds/vercel) for deployment behavior. Claims about the Redis World require its own evidence.

## Decisions carried forward from 001

- **D1** — The owner selected spec 10 by default on 2026-12-06. Specs 9 and 8 remain selectable with `WORKFLOW_SPEC_VERSION`.
- **D2** — The owner selected `better-world-redis`. Package publication requires separate authorization.
- **D3** — Keep `queueAuthMode: 'loopback'` with the key stored in the shared Redis prefix.
- **D4** — Support one Redis primary. Redis Cluster remains outside scope.

## Recommended defaults for the new plans

These choices keep existing applications compatible while addressing the audit. They are planning recommendations.

- Preserve at-least-once delivery. Keep operation receipts bounded, fence lease transitions and require application idempotency for irreversible effects.
- Keep immediate close by default. Offer a drain interval, strict routing for immutable deployment IDs, checked user-stream access and SDK encryption as opt-ins. Keep the built-in HTTP protocol strict and handle intentional custom acknowledgements explicitly.
- Preserve default retention unless the SDK requests zero retention or an operator deliberately applies pruning. Block unsupported zero-retention starts until the required protections are active.
- Derive capacity limits from measured workloads. A strict external quota needs an authority that survives the same Redis failure.

## Findings considered and rejected

- Plan 001 avoided importing `@workflow/world-local` for queue handling because it brings in filesystem behavior. It also declined to fork `@brickkit/redis-world`, `@workflow-worlds/redis` or `@fantasticfour/world-redis` because they lacked the required in-band fence at review time.
- Keep the repository's own E2E harness. The pinned upstream community World lane was disabled.
- Keep the application clock for rate decisions and hook retention to preserve SDK semantics and fake-clock tests. Queue deadlines use Redis time.
- The original deferral of `events.createBatch` is revisited in 017. Invocation, queue holds, analytics, bulk cancellation, upstream registration and publishing remain outside this audit.
