# Plan 014 — Expose worker health, queue lag and Redis pressure safely

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/index.ts src/config.ts src/context.ts src/redis.ts src/queue/queue.ts src/queue/worker.ts src/queue/parked.ts src/queue/recovery.ts src/lua/queue.ts src/streamer.ts src/maintenance.ts src/diagnostics.ts test/diagnostics.test.ts bench/workflows.bench-test.ts README.md docs/redis-recovery.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — M
- **Risk** — MED
- **Depends on** — [008](008-deployment-recovery.md), [009](009-redis-disaster-recovery.md), [010](010-bounded-maintenance.md), [012](012-payload-retention.md)
- **Category** — dx
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

A healthy Redis connection can coexist with a stalled subscriber, a queue full of ineligible jobs, lost leases or a broken delivery target. Operators need to distinguish those conditions and see data-loss risks such as eviction and replication lag before raising traffic. Measurements must stay cheap when Redis or the monitoring consumer is slow.

## Current state

`src/redis.ts` centralizes script calls. The worker calculates due times, retries and renewals. `WorldContext` in `src/context.ts` carries shared dependencies. Existing logging is scattered. Queue indexes, the parked state, cleanup cursors and deployment routing now provide bounded sources for health and backlog data. Follow `resolveConfig` in `src/config.ts` for opt-in settings.

```text
src/redis.ts:39  export async function evalScript(
src/redis.ts:55  export async function evalScriptBuffer(
src/queue/worker.ts:255  function schedulePoll(nextDueMs: number | undefined, idle: boolean): void {
src/queue/worker.ts:479  console.warn(
src/queue/worker.ts:589  await run(QUEUE_EXTEND, [config.visibilityTimeoutMs, ...pairs]);
README.md:118  instance for the retained history and set `maxmemory-policy noeviction`:
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/diagnostics.test.ts test/queue-parked.test.ts test/queue-fairness.test.ts test/worker-crash.test.ts test/deployment-recovery.test.ts test/maintenance.test.ts test/streamer.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Add a typed, optional diagnostics sink and a read-only Redis-specific health snapshot. Keep the SDK interface, default startup behavior, lazy consumers and producer-only mode intact. Avoid requiring a telemetry vendor or opening a network listener.
- Use an allowlist of fixed metric names, units and finite labels. Never export payloads, auth material, tokens, raw names, run IDs, message IDs, URLs, stack traces or arbitrary error text as dimensions.
- Separate locally measured monotonic durations from Redis due time and caller time. Treat missing permissions for INFO or CONFIG as unknown, keep diagnostics bounded and never reconfigure Redis.

## Scope

- **May modify** — `src/index.ts`, `src/config.ts`, `src/context.ts`, `src/redis.ts`, `src/queue/queue.ts`, `src/queue/worker.ts`, `src/queue/parked.ts`, `src/queue/recovery.ts`, `src/lua/queue.ts`, `src/streamer.ts`, `src/maintenance.ts`, `bench/workflows.bench-test.ts`, `README.md`, `docs/redis-recovery.md`.
- **Create** — `src/diagnostics.ts`, `test/diagnostics.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Deploying monitoring infrastructure, changing provider settings, selecting universal alert thresholds and implementing SDK analytics.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Define states and a metric contract

Separate liveness from readiness for producer-only, worker starting, ready, polling with degraded pub/sub, no eligible target, draining, disconnected and closed. Return independent flags so concurrent faults remain visible. A producer is ready with a working command path. A consumer also needs an eligible target, fresh polling or occupied slots with timely renewals, and no active drain. Degraded pub/sub alone permits readiness while polling works. A missed full visibility window with active leases makes renewal stale. Report long delivery age separately, without classifying healthy renewals as lease loss. Report last successful claim loop and heartbeat times, active deliveries, subscription retries and queue depth by state. Derive oldest eligible delay from the eligible due score and Redis time. Exclude future timers and foreign deployments. Report parked age and last successful recovery separately.

### 2. Instrument without blocking writes

Observe claim results including idle polls, gate waits and reruns, retries by bounded reason, target pauses, lease losses, drain timeouts, redrives, script latency, recovery and cleanup lag. Count calls consistently across `NOSCRIPT` fallback. Isolate sink exceptions and blocked promises through bounded buffering or coalescing with a drop counter. Stop and unref resources on close. Replace unsafe delivery logging where encountered.

### 3. Check Redis and document response

Sample memory headroom, evictions, persistence status, maxmemory policy, replication role and lag and approximate application-to-Redis clock skew at a bounded cadence. Classify `noeviction`, unsafe policy and unavailable settings independently. Document signal definitions, sampling cost, interpreting zero maxmemory, a managed-provider fallback and alert-to-runbook actions. Derive example thresholds from a measured workload, with owners to supply actual service targets.

## Test plan

- In `test/diagnostics.test.ts` follow `test/queue-wake.test.ts` and `test/queue-http.test.ts` to induce a stale eligible message, future-only queue, absent prefix, auth refusal, lost lease, parked item, redrive, failed subscription and close. Assert one loss for one invalidated lease, one park and one redrive for one recovered generation, and zero eligible age for future-only work. Combine a subscription fault with an absent target and verify both flags and readiness.
- Feed fixture responses for restricted ACLs, unknown replica lag, active evictions, policy mismatch and clock skew. Compare the real snapshot to a disposable Redis instance. Check no command changes server state.
- Use a throwing sink, one that never settles, and many unique synthetic IDs containing secret sentinels. Assert bounded buffers and series count, no secret in captured signals, timely settlement, and no leaked timer. Compare `BENCH_WORLDS=redis pnpm bench` with diagnostics off and on using the same workload. Add a test-only toggle to the benchmark setup if needed.

## Done criteria

- [ ] Known failure scenarios produce distinguishable health states and actionable measurements with defined units. Missing provider data is explicit.
- [ ] A failed collector cannot block delivery, expand memory without bound or expose a test sentinel. Record measured overhead and any sampling gaps.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 014 in the index.

## STOP conditions

Pause any probe requiring privileged changes or sensitive labels. If lag cannot be measured reliably for a topology, return unavailable and describe the provider metric needed. Report the specific blocker and continue unaffected checks.

## Maintenance notes

When adding a queue state, define its eligibility, age and recovery signal together. Verify that diagnostics remain optional for applications using only storage.
