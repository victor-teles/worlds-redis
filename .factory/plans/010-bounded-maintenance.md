# Plan 010 — Bound hook expiry, listing and terminal cleanup work

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/lua/events.ts src/lua/hooks.ts src/lua/storage.ts src/storage/hooks.ts src/storage/events.ts src/maintenance.ts src/index.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/hooks.test.ts test/hook-force-claim.test.ts test/maintenance.test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [001](001-redis-world.md) (complete)
- **Category** — perf
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

Listing one hook after 10,000 retained hooks expired returned zero rows, took about 47 ms locally and left all 10,000 entries indexed. A long Lua call delays claims and heartbeats on the same Redis primary. Terminal cleanup can also walk all hooks and waits in one call. Use bounded operations and make expired data reclaimable without weakening token ownership.

## Current state

`src/lua/hooks.ts` loops until it fills the visible page. `release_run_resources` traverses every wait and hook when a run terminates. `S.token_is_live` and `S.delete_hook` in `src/lua/storage.ts` are the ownership exemplars. `src/storage/hooks.ts` returns a cursor based on the last visible ID.

```text
src/lua/hooks.ts:51  local batch = math.max(req.limit + 1, 100)
src/lua/hooks.ts:55  while true do
src/lua/events.ts:295  local function release_run_resources()
src/lua/events.ts:297  for _, waitId in ipairs(redis.call('SMEMBERS', waits)) do
src/lua/events.ts:301  for _, hookId in ipairs(redis.call('ZRANGE', K.runHooks(runId), 0, -1)) do
src/storage/event-request.ts:31  export const HOOK_RETENTION_LIMIT_MS = 30 * DAY_MS;
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/maintenance.test.ts test/hooks.test.ts test/hook-force-claim.test.ts test/hook-resume-dedup.test.ts test/atomic-start-hook.test.ts test/events-lifecycle.test.ts test/queue-lease.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Preserve the SDK's minimum retention up to 30 days, active-run ownership even beyond a retention timestamp, start-hook reservations, explicit disposal, force-claim records and resume deduplication. Use the calling process clock through `ctx.now()`.
- Keep list sorting and cursor semantics for global and per-run reads. Physical cleanup may lag. Visibility and the right to claim a token must change at the correct logical instant.
- Cap work per script and maintenance turn. No whole-keyspace scan, large collection materialization or unbounded synchronous startup migration.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/lua/events.ts`, `src/lua/hooks.ts`, `src/lua/storage.ts`, `src/storage/hooks.ts`, `src/storage/events.ts`, `src/index.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/hooks.test.ts`, `test/hook-force-claim.test.ts`, `README.md`.
- **Create** — `src/maintenance.ts`, `test/maintenance.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Deleting retained user payloads on request, changing the 30-day cap, blanket key expiry and automatic pruning of run histories.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Index expiry and terminal work

Add an ordered expiry index and durable terminal cleanup cursors. Maintain them alongside hook creation, start admission, disposal and takeover. At finish record cleanup atomically and remove at most one bounded page. Make stale hooks immediately unreadable and reclaimable by the same eligibility rule before physical deletion. Verify wait reads and late completions respect terminal state.

### 2. Reap safely

Use bounded pages with owner and deadline revalidation at deletion. If expiry occurs during an active run, avoid repeatedly scanning it at the head and schedule reconsideration at finish. Check both run and hook before deleting any token or global reference. Avoid cursor skips when deleting from the collection being traversed. Backfill old entries in resumable pages using existing indexes.

### 3. Bound listing and process lifetime

Give each list script a maximum visited-ID count. Return a continuation based on the last examined ID when filtering consumed the budget. Ensure no visible lookahead row is skipped. Test SDK callers across an empty intermediate page. If required, combine slices asynchronously in Node while yielding between calls. Run cleanup via a bounded worker tick with an explicit maintenance entry for deployments with workers disabled. Stop timers on close and resume from Redis after restart.

## Test plan

- In `test/maintenance.test.ts` seed 10,000 retained hooks, finish runs, advance only the application clock past expiry, then request one visible row. Instrument examined counts per script and verify eventual removal without unrelated traffic. Repeat with live rows at both ends and many waits on a single finishing run.
- In `test/hooks.test.ts` traverse ascending and descending global and run lists, including sparse pages and old data. In `test/hook-force-claim.test.ts` race reaping with reassignment, disposal and a live owner beyond expiry. Assert tokens, hook IDs and both logs.
- Run two reapers and a concurrent queued delivery through several heartbeats. Kill or close one reaper between pages, verify progress, and record script duration and lease outcomes before and after on the same fixture.

## Done criteria

- [ ] Every Lua turn respects an asserted work bound. All 10,000 expired references eventually disappear and valid hooks remain reachable exactly once in pagination.
- [ ] Terminal cleanup resumes safely, the new owner survives stale deletion, and the concurrent delivery keeps its lease.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 010 in the index.

## STOP conditions

Pause a cleanup transition if ownership cannot be verified, metadata needed for replay would be lost or an SDK cursor cannot safely expose or traverse a partial page. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Treat 47 ms as one workload observation. Inspect worst-case Lua work and heartbeat delay whenever collection indexes change. Keep cleanup safe to stop and replay.
