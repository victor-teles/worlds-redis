# Plan 006 — Drain active deliveries and stop work on lost leases

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/config.ts src/queue/worker.ts src/queue/delivery.ts src/queue/queue.ts src/lua/queue.ts src/index.ts src/redis.ts test/queue-http.test.ts test/queue-lease.test.ts test/worker-crash.test.ts test/fixtures/worker.mjs README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [005](005-delivery-recovery.md)
- **Category** — bug
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

Shutdown aborts active work and returns it to the queue immediately. Heartbeats discard the IDs Redis reports as lost. A handler that ignores cancellation can overlap its successor. A previous child-process kill recovered delivery 2 after 749 ms with a 700 ms lease. Use that observation as a positive control.

## Current state

`src/queue/worker.ts` tracks controllers by lease. `QUEUE_EXTEND` returns lost message IDs. `close` clears heartbeat before releasing all entries. `src/index.ts` closes queue, streams and Redis in that order. Follow the lease takeover assertions in `test/queue-lease.test.ts` and the abort test in `test/queue-http.test.ts`.

```text
src/queue/worker.ts:589  await run(QUEUE_EXTEND, [config.visibilityTimeoutMs, ...pairs]);
src/queue/worker.ts:626  clearInterval(heartbeatTimer);
src/queue/worker.ts:632  for (const entry of entries) entry.controller.abort();
src/lua/queue.ts:465  * then `messageId, lease` pairs. Reply: `{ 'ok', lostId... }`.
src/lua/queue.ts:481  reply[#reply + 1] = id
src/index.ts:77  await queue.close();
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/worker-crash.test.ts test/queue-http.test.ts test/queue-lease.test.ts test/queue-gate.test.ts test/queue-wake.test.ts test/queue-parked.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Keep `close(): Promise<void>` idempotent. Add a validated nonnegative drain interval using options over environment over default zero. Preserve immediate shutdown at zero and keep normal step lifetime independent of the drain deadline.
- All settlements remain fenced by message ID and lease. A lost lease requires relinquishing local authority. Cancellation is cooperative. Never imply that stale external side effects stop automatically.
- Preserve the SDK in-band fence, delivery and handoff counts, pending wakes, and borrowed Redis ownership. Keep run and stream dependencies usable until active work has finished.

## Scope

- **May modify** — `src/config.ts`, `src/queue/worker.ts`, `src/queue/delivery.ts`, `src/queue/queue.ts`, `src/lua/queue.ts`, `src/index.ts`, `src/redis.ts`, `test/queue-http.test.ts`, `test/queue-lease.test.ts`, `README.md`.
- **Create** — `test/worker-crash.test.ts`, `test/fixtures/worker.mjs`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Process-wide signal handlers in the library, forced application exits, deployment routing or an exactly-once execution contract.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Track ownership precisely

Snapshot each heartbeat pair with its controller and lease. Apply returned lost IDs only to that snapshot and only while the same lease is active. Abort the associated Request, stop its renewals and suppress stale outcomes. Bound renewal calls and handle an unconfirmed renewal past the last safe lease deadline conservatively. Keep timers from overlapping indefinitely.

### 2. Separate quiescing from final close

Stop claims, polls, retries of subscription startup and wake handling first. Return any claim arriving after that point. Track delivery promises, allow current work to settle and continue heartbeats until empty or the configured monotonic deadline. Ensure old `closing` checks do not suppress valid settlements during drain. Cancel remaining requests at the deadline, release only owned leases and close transports. Use one shared cleanup allowance of at most one visibility interval beyond the drain deadline for pending commands, releases and owned transport teardown. Fall back to lease expiry when Redis stalls. Never wait on an uncooperative handler beyond drain expiry.

### 3. Document rolling restart behavior

Expose a sanitized warning or signal for lost and overdue deliveries. Document calling close from the host, allowing enough host termination grace, application idempotency and the zero-interval rollback. Keep the default path compatible with existing HTTP tests.

## Test plan

- In `test/worker-crash.test.ts` fork `test/fixtures/worker.mjs` against the built package, with explicit isolated URL and prefix. Synchronize on handler entry over IPC, send SIGKILL only to that child, and start a successor without new traffic. Assert same ID, delivery 2 after lease expiry, one successful settlement, and teardown on failure.
- Extend `test/queue-lease.test.ts` for a slow inline delivery over several renewals, a delayed old heartbeat after reacquisition of the same ID, event-loop stall in the child, ignored cancellation and concurrent closes. Keep deadlines bounded with scheduling tolerance.
- Extend `test/queue-http.test.ts` for completing before drain expiry, timeout during a response, no new claims and immediate-close compatibility. Stall the Redis reply path. Assert close settles within drain plus one visibility interval plus test scheduler tolerance. Check no pending timers or unhandled rejections.

## Done criteria

- [ ] Draining keeps active leases renewable until settlement. Deadline and shutdown races return within the test budget.
- [ ] Stale ownership cannot abort or settle a newer lease. A killed worker's message safely progresses on Redis 7.0 and 8.x.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 006 in the index.

## STOP conditions

Pause any design that requires changing the SDK handler signature, closing a borrowed connection or settling work after lease loss. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review every early return in the delivery loop when adding shutdown states. A successful SIGKILL drill models process loss with one intact Redis history.
