# Plan 016 — Batch queue sends with ordered per-message results

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/queue/queue.ts src/lua/queue.ts src/redis.ts src/operations.ts test/queue-batch.test.ts bench/workflows.bench-test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P2
- **Effort** — M
- **Risk** — MED
- **Depends on** — [015](015-release-evidence.md)
- **Category** — perf
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

The SDK can publish a wide fan-out through one optional method. The current Redis path already pipelines concurrent writes in one tick. Additional batching is worthwhile only if it reduces real fan-out cost while preserving per-message failure and retry behavior.

## Current state

`createQueue` currently exposes one `queue` operation and returns an SDK `MessageId`. `src/redis.ts` enables auto-pipelining. Follow the single-send preparation, operation receipts, deployment targeting and queue auth filtering. `node_modules/@workflow/world/dist/queue.d.ts` defines `QueueBatchResult` and the optional method.

```text
src/queue/queue.ts:99  const queue: Queue['queue'] = async (queueName, message, opts) => {
src/queue/queue.ts:117  `msg_${generateId()}`,
src/queue/queue.ts:140  return { messageId: MessageId.parse(String(reply[0])) };
src/redis.ts:240  enableAutoPipelining: true,
bench/workflows.bench-test.ts:23  const RUNS = Number(process.env.BENCH_RUNS ?? 200);
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/queue-batch.test.ts test/queue-lease.test.ts test/queue-fairness.test.ts test/queue-parked.test.ts test/deployment-recovery.test.ts test/lost-reply.test.ts test/retention.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Comparison | `BENCH_RUNS=200 BENCH_WORLDS=redis pnpm bench` | Matched baseline and candidate samples |
| SDK smoke | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | Packed package exercises fan-out |

## Implementation rules relevant to this plan

- Implement `queueBatch(queueName, messages)` on one logical queue. Preserve order and cardinality across physical splits. Success has no error and a message ID or SDK-permitted null. Failure carries `messageId: null`, a safe error and `retryable`. Throw only for a request-level failure with no entry outcomes known.
- Ignore `experimental_hold` and never report a held result. Preserve per-entry delay, deployment, key, body, caller header filtering, gate eligibility and lazy startup. Keep the normal single-send fallback working.
- Limit entries and bytes per transport operation. Preserve stable operation IDs during internal recovery. A new external batch call needs per-message keys to deduplicate still-live sends.

## Scope

- **May modify** — `src/queue/queue.ts`, `src/lua/queue.ts`, `src/redis.ts`, `src/operations.ts`, `bench/workflows.bench-test.ts`, `README.md`.
- **Create** — `test/queue-batch.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Event batching, queue holds, new queue serialization formats and exactly-once promises across independent unkeyed calls.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Measure the existing path

Use `bench/workflows.bench-test.ts` to capture time to first step, full fan-out latency, commands per job, Redis CPU and claim latency for small and wide workflows. Include the current concurrent `queue` path with auto-pipelining on. Record client, Redis, payload distribution, sample count and concurrency before optimizing.

### 2. Share per-message preparation

Factor the existing validation, routing, encoding and receipt allocation into reusable logic. Retain original input positions and record validation errors per entry. Use bounded binary-safe groups of the existing enqueue script or a bounded multi-entry script with independent validation. Keep each entry atomic. Avoid per-entry round trips for script loading and delivery startup.

### 3. Reconcile partial outcomes

Map every result to its input even after grouping or a lost subreply. Resolve known receipts, isolate retryable unknowns, classify permanent failures and preserve live key schedules without replaying successful entries. If an unkeyed send loses its reply with no surviving receipt, report an explicit ambiguous non-retryable error for that entry. Do not encourage whole-batch replay if any unprotected entry could be duplicated. Kick consumers after accepted work even if a sibling failed. Expose the optional method only after measuring a repeatable benefit. Otherwise retain the single path, report evidence and leave the optimization deferred.

## Test plan

- In `test/queue-batch.test.ts` cover empty, single and multi-page input, duplicate keys, delayed and gated work, reserved headers, malformed entries, mixed routing and never-held results. Reuse `test/queue-helpers.ts` and `test/queue-lease.test.ts`.
- Lose a reply between groups via `test/redis-faults.ts`, exercise a cold script and retry a keyed group. Assert ordered results of equal length, one live owner, stable receipts, no step counter reset and correct permanent versus transient errors.
- Compare multiple warmed samples on Redis 7.0 and 8.x. Check busy-worker and small-batch latency as well as throughput. Exercise the packed package through a temporary test-only World wrapper that counts `queueBatch` calls in a real SDK fan-out. Repeat with the method omitted and count single sends. Assert identical workflow outputs and no duplicate branch execution. Test one unresolved unkeyed send beside a successfully reconciled sibling.

## Done criteria

- [ ] Every accepted entry has an accounted delivery and the SDK receives exactly one ordered result per input under partial failure.
- [ ] Measurements show a repeatable fan-out gain above run-to-run noise without a material regression in claim latency. Record the baseline, spread and result before enabling.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 016 in the index.

## STOP conditions

Withhold the method if partial results cannot be recovered safely, the benchmark cannot distinguish a benefit, or the SDK needs a public contract change. Record a measured no-benefit outcome as REJECTED with rationale. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Recheck whether ioredis already eliminates the bottleneck after each major client upgrade. Removing the optional method restores the SDK single-message fallback.
