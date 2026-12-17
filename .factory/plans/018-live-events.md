# Plan 018 — Deliver ordered live events with a reliable polling fallback

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/index.ts src/storage/events.ts src/storage/event-feed.ts src/lua/events.ts src/lua/event-batch.ts src/redis.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/event-feed.test.ts bench/workflows.bench-test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P2
- **Effort** — M
- **Risk** — MED
- **Depends on** — [015](015-release-evidence.md)
- **Category** — perf
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

An orchestrator waiting on a background step or hook currently discovers new log entries by polling or another queue turn. The SDK can use a live feed to reduce that delay. It polls less often when subscribed, so a feed that silently stalls can make progress worse.

## Current state

`src/storage/events.ts` already reads dense slots through `readSlots` and decodes the same data returned by `list`. `createSignals` in `src/redis.ts` shares a subscriber and tracks outstanding subscribe calls. `src/keys.ts` separates terminal run and stream wake channels. The lifecycle in `src/streamer.ts` is the local example for cleanup and lost notifications.

```text
src/storage/events.ts:122  async function readSlots(runId: string, slots: number[]): Promise<Event[]> {
src/storage/events.ts:334  async function list(params: ListEventsParams): Promise<EventListResponse> {
src/keys.ts:84  wakeRunChannel(runId: string): string;
src/keys.ts:89  wakeStreamChannel(name: string): string;
src/redis.ts:205  // A failed SUBSCRIBE: forget the channel so the next call retries.
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/event-feed.test.ts test/events-log.test.ts test/in-band-fence.test.ts test/retention.test.ts test/streamer.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Benchmark | `BENCH_RUNS=200 BENCH_WORLDS=redis pnpm bench` | Comparable feed and poll samples |
| Packed SDK | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | Real orchestration and fallback work |

## Implementation rules relevant to this plan

- Match `node_modules/@workflow/world/dist/interfaces.d.ts`. `events.subscribe(runId, afterSlot, onEvent, options?)` immediately returns an idempotent synchronous unsubscribe function. Deliver slots strictly above the cursor, in order, at most once per subscription and without gaps while healthy. Match `list` with `resolveData: 'all'` including expiry guards.
- Never throw synchronously on transport failure. Report involuntary termination through `options.onError` once so the runtime resumes normal polling. Never call `onEvent` after unsubscribe returns. Queue delivery and the durable log remain authoritative.
- Publish only a hint. Never put payloads in channels. Retain existing terminal and stream wake semantics. Integrate `src/lua/event-batch.ts` only if event batching exists at execution time. A single-write World must work on its own.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/index.ts`, `src/storage/events.ts`, `src/lua/events.ts`, `src/redis.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `bench/workflows.bench-test.ts`, `README.md`.
- **Only if already present** — `src/lua/event-batch.ts`. Leave this path absent if the optional batch plan has not shipped.
- **Create** — `src/storage/event-feed.ts`, `test/event-feed.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Changing SDK polling defaults, new external subscription endpoints, cross-run feeds or requiring event batching.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Publish a durable-log hint

Add a prefix-scoped per-run event channel. Publish a small high-water hint inside successful commit paths, including both sides of a force-claim, terminal transitions and batch survivors where available. Avoid publishing on rejected or duplicate attempts. Coalesce hints per run and keep channel traffic bounded.

### 2. Subscribe and catch up

Install the listener asynchronously, then read the durable high-water slot and catch up from the exclusive cursor in bounded pages. Buffer only a pending high-water mark. Serialize delivery and advance a cursor once per delivered slot. Recheck after each page, on wakes and at a bounded fallback interval. Cover commits racing initial subscription, lost pub/sub, multiple writers, stalled callbacks and older publishers. A missing slot must trigger recovery or end the feed before any later slot is delivered.

### 3. Stop completely

Guard callbacks with a closed flag before and after awaits and between events. Handle cancellation inside the callback and late completion of subscribe. Release shared listeners by reference count and cancel timers on unsubscribe or World close. Bound setup and read stalls to one SDK feed polling interval, configurable in tests. On timeout, unexpected shutdown, World close, a thrown callback or unrecoverable transport failure, detach and notify `onError` once asynchronously so the runtime can resume normal polling immediately. Explicit unsubscribe is silent and suppresses late errors. Keep the optional method absent unless wake latency or Redis load improves repeatably without worsening correctness.

## Test plan

- In `test/event-feed.test.ts` follow `test/events-log.test.ts` to compare slot IDs, resolved bytes and dates with a full list after an exclusive cursor. Use two World instances, concurrent appends, a write during setup, duplicate and dropped hints, multiple pages, expired payloads, force-claim and optional batches.
- Interrupt pub/sub and command reads separately. Exercise subscription rejection, an artificial gap, callback unsubscribe, double cancellation, cancellation before setup resolves and World close. Count callbacks, onError calls, active listeners and timers. No callback may arrive after cancellation.
- Run a real SDK workflow blocked on a step or hook with the feed enabled, disabled and forced to terminate. Use a temporary test-only wrapper around the packed World to count subscriptions, terminate one after registration via its error callback, and observe subsequent SDK log polling. Verify fallback completion without a new producer. Measure wake latency, polls, subscriber count and Redis load against the same polling baseline.

## Done criteria

- [ ] The observed feed equals the inclusive durable tail starting at afterSlot + 1, in order and without repeated slots. Failure reports once and the runtime resumes polling.
- [ ] No leaked resources or post-unsubscribe events. Record a repeatable latency or load benefit without degraded fallback before exposing the optional method.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 018 in the index.

## STOP conditions

Withhold the feed if a storage path can expose expired data, produce gaps or silently leave the SDK on slow polling. Preserve the working polling path if measured gains are inconclusive. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review notification coverage on every new writer and recheck SDK feed polling behavior after upgrades. A durable reread must remain sufficient when a publisher disappears.
