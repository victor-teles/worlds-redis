# Plan 004 — Preserve pending wakes and bound gate cleanup

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/lua/queue.ts src/queue/queue.ts src/queue/worker.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/queue-gate.test.ts test/queue-lease.test.ts test/gate-recovery.test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P0
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [003](003-consumer-progress.md)
- **Category** — bug
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

A wake arrived while an orchestrator held its run gate. The owner requested a 60-second retry. The only remaining due message was delayed by about 59 seconds. A busy gate also releases its entire waiting list in one Lua call, which can block unrelated leases.

## Current state

`isCoalescible` classifies messages that a reread of the run log can cover. Claim deletes the absorbed message and increments a pending count. `QUEUE_REQUEUE` calls `releaseGate`, which deletes the count and drains the whole list. Match the lease checks in `leasedWith` and the timing assertions in `test/queue-gate.test.ts`. The [Postgres run lease](https://github.com/vercel/workflow/blob/5382eb33794c83aafd5fb1131aa88558b7167cf1/packages/world-postgres/src/run-lease.ts) is a reference for retaining a pending wake.

```text
src/queue/queue.ts:40  function isCoalescible(message: Record<string, unknown>): boolean {
src/lua/queue.ts:97  local waiting = redis.call('LRANGE', wk, 0, -1)
src/lua/queue.ts:287  -- Coalesced: acknowledged now, covered by the owner's re-run.
src/lua/queue.ts:292  deleteMessage(id)
src/lua/queue.ts:437  releaseGate(m[1], id, now)
src/queue/worker.ts:49  export const MAX_COALESCED_RERUNS = 32;
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/gate-recovery.test.ts test/queue-gate.test.ts test/queue-wake.test.ts test/queue-lease.test.ts test/queue-fairness.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Keep per-prefix, per-run exclusivity. Start input, legacy hook input, invocation, nonempty `completeWaits` and recovery messages retain their own IDs and bodies. Preserve SDK exemptions for steps, intermediate wait hops and older specs.
- A spec 9+ zero-timeout handoff keeps the gate and attempt. An immediate rerun keeps the same lease, invocation start and attempt, with a cap of 32 per hold. Preserve the first absorbed hook timing, trace carrier and wake event ID.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/lua/queue.ts`, `src/queue/queue.ts`, `src/queue/worker.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/queue-gate.test.ts`, `test/queue-lease.test.ts`, `README.md`.
- **Create** — `test/gate-recovery.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Changing SDK coalescing eligibility, delivery retry caps or external handler semantics.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Give a pending wake durable representation

Keep one representative wake with enough metadata to reschedule it independently of the owner. Coalesce subsequent equivalent signals and preserve the first relevant resume metadata. Ensure the representative is never simultaneously due and covered. Reconcile live step keys and operation receipts without resetting the owner.

### 2. Cover each exit from ownership

Use a single lease-fenced decision for ACK, rerun, handoff, positive retry, error, immediate release and expired lease. Consume pending only when a rerun or handoff will cover it. If the gate is freed without coverage, make one wake due now on all indexes and leave the original retry delayed. Preserve pending through owner death. Provide the same release path for a later parked transition.

### 3. Limit release work

Replace full-list reads with a fixed-size FIFO transfer and persist residual work in a discoverable drain index. Continue under the normal claim pump even after worker death. Revalidate run gate ownership on every page. Prevent new arrivals bypassing an older waiter indefinitely. Support old count-only gates with a safe log-only wake or drain existing owners before cutover. Document the deployment sequence in `README.md` and finish outstanding pages before downgrading.

## Test plan

- In `test/gate-recovery.test.ts` use `held` and inspect Redis until coalescing is proven. Release to a positive timeout or transport retry and observe one prompt wake before the original retry becomes due. For non-rerun ACK, assert owner removal and exactly one prompt wake. Repeat with several wakes and inspect timing fields.
- Keep `test/queue-gate.test.ts` coverage of rerun 32, handoff, spec 8 and non-coalescible bodies. In `test/queue-lease.test.ts` expire an owner during transfer and refuse its late ACK.
- Queue more than two drain pages of distinct waiters, stop between pages and restart without a publish. Assert each ID is accounted for, no simultaneous owners, bounded transfers and no abandoned waiter index.

## Done criteria

- [ ] An absorbed wake survives the 60-second delay scenario without advancing the owner's own deadline.
- [ ] Every transfer respects the page cap. Restart completes the remaining pages, and the terminal gate, wait list and indexes agree.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 004 in the index.

## STOP conditions

Pause if a legacy gate lacks enough information for a legal wake and a drain-first upgrade is infeasible, or if satisfying the test requires replaying input-bearing messages. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review rerun coverage whenever eligibility or settlement changes. A count alone cannot reconstruct a data-bearing delivery.
