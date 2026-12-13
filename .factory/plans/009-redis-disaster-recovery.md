# Plan 009 — Correct failover guarantees and rehearse Redis recovery

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- README.md docs/redis-recovery.md scripts/redis-recovery.mjs .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [001](001-redis-world.md) (complete)
- **Category** — docs
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

The README says a lost reservation cannot over-admit. In two controlled Redis 8.8.0 trials a deliberately stale replica admitted a second call under a one-per-minute key after 45 ms and 52 ms. Both instances used AOF with `appendfsync always`. These observations demonstrate a possible loss of history, with no estimate of frequency on managed infrastructure.

## Current state

`README.md` describes one primary with asynchronous replication. `src/keys.ts` defines a shared rate key, `src/lua/queue.ts` recovers expired leases and `src/redis.ts` handles uncached scripts. Follow the real admission requests in `test/rate-limits.test.ts`. Use [Redis replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/) to explain the boundary between local persistence and replication.

```text
README.md:100  - **Replication is asynchronous.** On failover a replica can lack the most
README.md:103  run reloads), and a just-reserved rate slot can be lost (capacity is lost,
README.md:104  never over-admitted).
src/keys.ts:68  rate(key: string): string;
src/lua/queue.ts:257  local expired = redis.call('ZRANGEBYSCORE', K.queueInflight(), '-inf', fmt(now),
src/redis.ts:39  export async function evalScript(
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/rate-limits.test.ts test/rate-parity.test.ts test/queue-lease.test.ts test/events-log.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| New drill after build | `node scripts/redis-recovery.mjs --scenario all` | Every scenario asserts its own outcome and cleans up |

## Implementation rules relevant to this plan

- This drill creates its own loopback-only Redis processes with unique temporary directories and ports using a local `redis-server` binary. Refuse external endpoints and ignore inherited application connection settings. Verify child identity before any fault. Stop only owned processes and clean up on error.
- Use the built package, synthetic runs, an independent expected-write ledger and isolated key prefixes. Report version, AOF settings, replication position, timestamps and result categories without payloads or credentials.
- Distinguish intact AOF restart, point-in-time backup restore and asynchronous promotion. `WAIT` and AOF settings alone cannot guarantee a promoted replica has every acknowledged write.

## Scope

- **May modify** — `README.md`.
- **Create** — `docs/redis-recovery.md`, `scripts/redis-recovery.mjs`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Changing rate arithmetic, introducing consensus, exercising production infrastructure, selecting an organization's recovery objectives or silently resubmitting external side effects.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Correct the public guarantee first

Explain that losing a reservation can permit an extra admission. Loss may also affect runs, queue state, auth, receipts, hooks, deduplication and stream offsets. A fence only compares the history Redis still has. Describe application idempotency and enforcing strict external quotas at an authority that survives the same failure. Link a recovery runbook.

### 2. Rehearse intact restart and backup restore

Create queued, leased and delayed messages, a waiting hook, rate decision and binary stream. Record successful returns outside Redis. Crash and restart the same primary from AOF with always-sync, cold script cache and no fresh enqueue. Verify the full ledger. Separately take a consistent backup, add a known later write, restore into a fresh isolated instance and account for the known missing suffix. Verify keys, sequence positions, replay, timer ownership and stream contents.

### 3. Prove stale promotion explicitly

Synchronize two runs to a replica and verify offsets. Interrupt replication in the fixture, confirm the replica is behind, acquire a one-per-minute slot on the primary and verify absence on the replica. Stop the primary, promote the stale copy and attempt the second reservation inside a minute. Include a caught-up control which cannot immediately admit. Fail on a missing fault precondition or unexpected outcome.

### 4. Write the operator sequence

Document fencing old writers and consumers, retaining evidence, selecting a single authoritative copy, verifying backup integrity and keys, reconciling accepted IDs against external effects, recovering timers and subscriptions, testing one worker, and reopening gradually. Include rollback to a preserved copy, escalation on unresolved effects and fields for owners to set acceptable data loss and recovery time. Measure actual loss and time in the drill.

## Test plan

- Implement individually selectable `restart`, `restore` and `promotion` scenarios plus `all` in `scripts/redis-recovery.mjs`. Require nonzero exit on ledger mismatch, process failure, broken synchronization or timeout. Use bounded polling of actual Redis state.
- Repeat promotion with a healthy replica control. Exercise teardown after an intentional fixture failure. Verify no connections used an ambient URL and no temporary process survived. Run with supported Redis 7.0 and 8.x binaries and report any platform gaps.

## Done criteria

- [ ] The over-admission guarantee is removed and the runbook distinguishes persistence, restore point and replication lag.
- [ ] Intact restart loses no acknowledged fixture work. Restore and promotion account for the deliberately absent writes, including the duplicate admission and the healthy control.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 009 in the index.

## STOP conditions

Stop any drill if an endpoint or process cannot be proven disposable and owned. Do not infer a successful promotion if replication lag or write absence cannot be demonstrated. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Repeat drills after persistence, schema or provider changes. Managed-provider failover and service-specific recovery targets require separate operational evidence.
