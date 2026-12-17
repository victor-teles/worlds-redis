# Plan 012 — Honor zero retention and provide resumable payload pruning

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/index.ts src/maintenance.ts src/operations.ts src/lua/events.ts src/lua/runs.ts src/lua/hooks.ts src/lua/streams.ts src/lua/queue.ts src/lua/storage.ts src/lua/retention.ts src/storage/entities.ts src/storage/event-request.ts src/storage/events.ts src/storage/hooks.ts src/storage/runs.ts src/storage/steps.ts src/storage/snapshots.ts src/storage/retention.ts src/queue/queue.ts src/queue/worker.ts src/queue/parked.ts src/queue/recovery.ts src/streamer.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/retention.test.ts test/pruning.test.ts scripts/prune.mjs README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [008](008-deployment-recovery.md), [010](010-bounded-maintenance.md), [011](011-stream-ownership.md)
- **Category** — security
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

A finished run with `$retention` set to `"0"` still exposed input, output and stream bytes. Run and event records had no TTL. A timed cleanup alone leaves an exposure window. Make payloads unreadable at terminal commit, remove them in bounded retryable work and let operators prune finished data deliberately.

## Current state

`finish_run` releases waits and hooks. Run and step blobs, event data and copies live in different keys. Snapshots use direct SET. Queue bodies, parked work, wake timing, resume records and streams can outlive the run. Follow the entity filters in `src/storage/entities.ts` and the new durable cleanup cursors, stream ownership and message indexes supplied by the prerequisites.

```text
README.md:89  zero-retention purge, analytics, run encryption keys, deployment affinity.
src/lua/events.ts:363  local function finish_run(run)
src/lua/events.ts:393  release_run_resources()
src/storage/snapshots.ts:18  async save(runId: string, data: Uint8Array, metadata: SnapshotMetadata) {
src/keys.ts:20  /** hash: log slot → CBOR `eventData` encoded by Node. */
src/keys.ts:43  /** set: stream names written under a run. */
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/retention.test.ts test/pruning.test.ts test/maintenance.test.ts test/stream-ownership.test.ts test/queue-parked.test.ts test/deployment-recovery.test.ts test/events-lifecycle.test.ts test/hook-force-claim.test.ts test/dynamic-workflow-code.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Use `purgesUserDataOnFinish` and `readRunRetention` from `@workflow/world`. Only the literal `"0"` means purge. Preserve default retention for missing, malformed or unsupported nonzero values. Never infer time units.
- Separate metadata and user data per `node_modules/@workflow/world/dist/interfaces.d.ts` and `runs.d.ts`. Preserve IDs, names, statuses, timestamps, attributes, stream names, ordering, fences, dedupe decisions and retained token ownership. Keep active runs intact. Treat backups, replicas and data already delivered to clients as separate operational boundaries.
- Use bounded work, compare current state before destruction, and preserve the shared step, auth, hook and rate domains. Zero retention requires exclusive stream ownership for new user streams.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/index.ts`, `src/maintenance.ts`, `src/operations.ts`, `src/lua/events.ts`, `src/lua/runs.ts`, `src/lua/hooks.ts`, `src/lua/streams.ts`, `src/lua/queue.ts`, `src/lua/storage.ts`, `src/storage/entities.ts`, `src/storage/event-request.ts`, `src/storage/events.ts`, `src/storage/hooks.ts`, `src/storage/runs.ts`, `src/storage/steps.ts`, `src/storage/snapshots.ts`, `src/queue/queue.ts`, `src/queue/worker.ts`, `src/queue/parked.ts`, `src/queue/recovery.ts`, `src/streamer.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `README.md`.
- **Create** — `src/lua/retention.ts`, `src/storage/retention.ts`, `test/retention.test.ts`, `test/pruning.test.ts`, `scripts/prune.mjs`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Bulk cancellation, metadata expiry, guessing legacy stream ownership, automatic deletion of historical runs on upgrade and deleting real data during development.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Close the acceptance gap first

Inventory all copies of each payload and define a table of redacted SDK shapes, including dynamic code, errors, hook metadata, execution context, snapshots and queue copies. Until full protection is active, reject new zero-retention admissions before any mutation, including start-hook and resilient creation paths. Before allowing a zero-retention start, reject any run with pre-existing unknown or shared user streams. Maintain per-run ownership evidence as streams register, including before run creation. Atomically reserve the run for exclusive streams before admission and serialize that decision with conflicting writers. If preflight spans pages, compare an ownership generation at commit and retry on change. Fail closed for legacy ownership without proof. Do not advertise support during a mixed-version rollout. Keep already admitted legacy data behind an explicit inventory and migration step.

### 2. Enforce logical expiry at commit

Persist retention policy at creation. On completion, failure or cancellation, set a durable expiration marker and schedule cleanup in the same atomic transition. Handle terminal races and already-decided start candidates. Check expiry on response construction and all get, list, getMany, event report, hook, stream, snapshot, replay and redrive paths. Return SDK-compatible expired metadata and closed empty streams. Prevent late writes or queued resends from recreating payloads. Preserve SDK-required late `step_completed`, `step_failed` and `wait_completed` log transitions in redacted form. Check guards atomically or revalidate after multi-call reads before returning bytes.

### 3. Purge physical copies safely

Maintain per-run references to message, parked, stream and resume data as they are created. Traverse them and log slots in resumable bounded chunks. Check expiration, token and stream ownership on each deletion. Release any obsolete gate or scheduling state without triggering another payload delivery. Remove payload-bearing receipts and duplicate copies. Keep unknown or shared legacy names intact, flag unresolved records and never report full removal for them. Recover interrupted work on restart.

### 4. Expose deliberate pruning

Implement `runs.deleteDataMany` using the SDK request and result schemas. Accept 1–100 unique IDs, preserve order and totals, skip active runs without cancellation and distinguish `deleted`, `already_deleted`, `skipped`, `not_created`, `not_found` and `failed`. Retry unfinished cleanup. Only report deletion once required data is gone. For work beyond a bounded request, persist progress and report a retryable failure until cleanup completes. Add a dry-run-first script with explicit prefix, terminal cutoff, page limit, continuation and explicit apply mode. Report counts without payloads. Document upgrade order, backup limits and why downgrading to unguarded readers is unsafe.

## Test plan

- In `test/retention.test.ts` create unique synthetic sentinels for every inventoried copy. Cover direct and resilient starts, completed, failed, cancelled and late step outcomes, forced hooks, paginated reads, inflight and parked messages, live streams and snapshots. Pause cleanup, verify immediate redaction through the SDK, then inspect raw keys after cleanup. Race admission against a conflicting pre-creation stream writer. Require a refused admission or an exclusive owner with the second write refused. Include unknown, nonzero and missing retention controls.
- In `test/pruning.test.ts` validate all result shapes and totals, repeats, mixed IDs, interruption and resume, concurrent reapers, ownership changes, unknown streams and a run becoming terminal during selection. Test the script as a child process against disposable fixtures only. Dry-run must leave state unchanged. Define `node scripts/prune.mjs --help` and verify its examples use a disposable prefix. An apply invocation must require the explicit cutoff, prefix and apply switch.
- Use `test/events-lifecycle.test.ts` and `test/streamer.test.ts` for fixture patterns. Exercise beyond one page. Verify a retained hook still excludes another claimant while its payload is unreadable.

## Done criteria

- [ ] All terminal paths prevent new payload reads and late resurrection even with cleanup paused. Default and live runs remain unaffected.
- [ ] Every owned test sentinel disappears after bounded cleanup. Shared historical bytes are preserved and reported. Dry-run and repeat apply produce the documented results.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 012 in the index.

## STOP conditions

Pause enabling support if a required payload can still escape, a retained token must be released early, the SDK requires an unavailable expired representation or safe ownership cannot be established. Keep the explicit admission refusal in place until resolved. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review the inventory whenever a payload, index, new event writer or diagnostic is added. Record logical expiry time and physical cleanup lag separately. Test restores before enabling readers on old backups.
