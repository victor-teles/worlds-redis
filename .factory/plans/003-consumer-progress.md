# Plan 003 — Keep consumers polling and serve every eligible queue prefix

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/queue/worker.ts src/queue/queue.ts src/queue/handler.ts src/lua/queue.ts src/redis.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/queue-wake.test.ts test/queue-delivery.test.ts test/queue-fairness.test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P0
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [002](002-reconnect-safety.md)
- **Category** — bug
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

One failed subscription left a due message stranded after two starts and an enqueue. In a separate probe a restricted worker delivered behind 199 unrelated messages and stalled behind 200. It issued 399 EVALSHA calls in 1.05 seconds with a 500 ms fallback poll. Eligible messages need progress during both outages and uneven backlogs.

## Current state

`createWorker` caches its startup promise before subscription succeeds. `pump` asks `QUEUE_CLAIM` for the global head and filters it by registered prefixes. `schedulePoll` also sees the earliest ineligible deadline. `createSignals` in `src/redis.ts` already forgets failed subscriptions. Reuse that lifecycle and the `countClaims` pattern in `test/queue-wake.test.ts`.

```text
src/queue/worker.ts:90  const CLAIM_SCAN_LIMIT = 200;
src/queue/worker.ts:255  function schedulePoll(nextDueMs: number | undefined, idle: boolean): void {
src/queue/worker.ts:595  started ??= (async () => {
src/queue/worker.ts:596  unsubscribe = await ctx.signals.subscribe(
src/lua/queue.ts:263  local candidates = redis.call('ZRANGEBYSCORE', K.queueDue(), '-inf', fmt(now),
src/lua/queue.ts:331  local first = redis.call('ZRANGE', K.queueDue(), 0, 0, 'WITHSCORES')
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/queue-wake.test.ts test/queue-delivery.test.ts test/queue-fairness.test.ts test/queue-lease.test.ts test/queue-gate.test.ts test/lost-reply.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Preserve explicit and lazy startup, `skipWorkers`, worker concurrency, loopback probing, delayed wakeups and recovery of expired leases. Pub/sub is a hint. Redis state is authoritative.
- Keep unrestricted HTTP delivery and restricted in-process delivery distinct. An empty eligible set permits maintenance only. Use Redis time for due dates and visibility.
- Reuse the safe command policy for lost replies. Keep every Lua scan bounded independently of queue depth.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/queue/worker.ts`, `src/queue/queue.ts`, `src/queue/handler.ts`, `src/lua/queue.ts`, `src/redis.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/queue-wake.test.ts`, `test/queue-delivery.test.ts`, `README.md`.
- **Create** — `test/queue-fairness.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Deployment affinity, gate semantics, changing visibility defaults and replacing the queue backend.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Recover startup independently of notifications

Start polling and heartbeats once as soon as command and auth setup succeed. Resolve every concurrent `start()` once the command path and poll loop are ready, even if subscribing hangs. Reject command setup failures and allow a fresh start. Separately subscribe with bounded exponential backoff and jitter. Clear rejected startup state, serialize concurrent starts, handle disconnect and restore, and cancel timers and late subscriptions on close. A pending or failed subscription must never hold up polling or close.

### 2. Index the eligible work

Keep the global due set authoritative for unrestricted workers. Add per-prefix sorted sets with the same scores. Update enqueue, lease recovery, gate wait and release, handoff, retry, claim and removal atomically using shared due helpers. Recheck canonical state before a claim and remove stale references. Rotate fairly among eligible prefixes, cap work per turn and compute the next timer from eligible scores, expired-lease work and the normal fallback interval.

### 3. Keep older queues reachable

Backfill from the global set in resumable pages, compare each member and score again inside Lua, and continue periodic bounded repair while legacy writers remain. Keep a bounded advancing fallback during transition. Use a cursor resilient to removals and equal scores. A released or expired message must still be recoverable with only the canonical set after rollback. Wake the pump when eligibility changes.

## Test plan

- In `test/queue-wake.test.ts` reject the first subscribe, hang another one and interrupt an established subscriber. Start concurrently and lazily. Assert all starts settle within the test deadline even with a pending subscription. Deliver preexisting and delayed jobs with no new publish, keep a long lease alive, and assert one heartbeat loop and no post-close timers.
- In `test/queue-fairness.test.ts` preload 199, 200 and 10,000 earlier messages for an absent handler plus two eligible prefixes. Assert eventual service for both, no wrong handler and unchanged ineligible counts. After catch-up with no new wakes, bound idle claims to one per poll interval plus two over five intervals.
- Exercise legacy rows, stale indexes, tied scores, changing registrations, continuous arrivals and concurrent unrestricted consumers. Extend `test/queue-delivery.test.ts` for no target and producer-only mode.

## Done criteria

- [ ] One subscription fault heals without a new enqueue or restart. Both eligible prefixes advance behind 10,000 foreign messages.
- [ ] Idle claim counts meet the budget and due indexes agree after every covered transition and restart.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 003 in the index.

## STOP conditions

Pause an index cutover if it can strand legacy work, expose a message to an unregistered handler or require an unbounded migration on startup. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Every new transition into or out of due state must update all indexes. Inspect idle poll counts separately from migration work and pub/sub traffic.
