# Plan 008 — Route pinned runs to their build and recover only runnable work

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/config.ts src/index.ts src/queue/queue.ts src/queue/worker.ts src/queue/parked.ts src/lua/queue.ts src/queue/recovery.ts src/lua/events.ts src/storage/event-request.ts src/storage/events.ts src/storage/runs.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/deployment-recovery.test.ts test/queue-delivery.test.ts test/fixtures/worker.mjs README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [005](005-delivery-recovery.md), [006](006-worker-drain.md)
- **Category** — migration
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

A worker configured as v2 consumed a v1 run explicitly queued for v1. Three concurrent starts over 30 active runs with hooks and no delivery target queued 90 recovery messages. An incompatible build can replay the wrong code and a rolling restart can multiply load. Old work must resume even when no new traffic arrives.

## Current state

`src/index.ts` calls `reenqueueActiveRuns` on explicit startup. The SDK helper in `node_modules/@workflow/world/dist/recovery.js` pages pending and running runs, resolves the recorded queue namespace, stamps the run spec and sends a wake for each. Redis stores the deployment on the run but the queue reports a descriptive ID. Reuse the bounded prefix indexes, lease checks and parked state installed by the queue plans.

```text
src/index.ts:67  if (!config.skipWorkers) {
src/index.ts:68  await reenqueueActiveRuns(
src/queue/queue.ts:144  async getDeploymentId() {
src/queue/queue.ts:145  return ctx.config.deploymentId ?? 'redis';
src/lua/events.ts:270  'status', 'pending', 'deploymentId', r.deploymentId, 'workflowName', r.workflowName,
src/config.ts:80  options.deploymentId ?? nonEmpty(env.WORKFLOW_REDIS_DEPLOYMENT_ID),
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/deployment-recovery.test.ts test/queue-delivery.test.ts test/queue-fairness.test.ts test/queue-parked.test.ts test/gate-recovery.test.ts test/worker-crash.test.ts test/hook-force-claim.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Default compatibility | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | Packed package still handles shared deployments |

## Implementation rules relevant to this plan

- Default to the current shared, replay-compatible deployment model. Offer strict routing only for immutable build IDs. Advertise `capabilities.deploymentAffinity` only there and only once rerouting has been tested. Follow `node_modules/@workflow/world/dist/interfaces.d.ts` and [Vercel's deployment model](https://workflow-sdk.dev/worlds/vercel).
- Preserve `getRunQueueNamespace` with configured fallback, `getQueueTopicPrefix`, original spec and gate behavior. Keep step keys, hook tokens and rate limits shared per Redis key prefix. Do not set `queueLost` on a durable queue or put a blanket live key on orchestrator wakes.
- Respect `skipWorkers`. Explicitly starting at least one worker per active deployment must process old jobs without another send. Keep lazy startup available.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/config.ts`, `src/index.ts`, `src/queue/queue.ts`, `src/queue/worker.ts`, `src/queue/parked.ts`, `src/lua/queue.ts`, `src/lua/events.ts`, `src/storage/event-request.ts`, `src/storage/events.ts`, `src/storage/runs.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/queue-delivery.test.ts`, `test/fixtures/worker.mjs`, `README.md`.
- **Create** — `src/queue/recovery.ts`, `test/deployment-recovery.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Provisioning deployments, promoting old runs to new code, custom region routing, automatic redrive of quarantined work or changing default affinity.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Persist routing before claim

Add an opt-in configuration validated against a non-synthetic deployment ID. Use the persisted run's deployment as authoritative. For starts arriving before the run exists use the SDK start metadata and explicit `opts.deploymentId`, reject conflicting hints before mutation, and handle non-run messages separately. Persist routing through claims, requeues, gate wakes, handoffs, resumes, force-claim victims, parked redrive and recovery. Apply deployment and prefix eligibility even to HTTP consumers. A missing build leaves work visible and pending.

### 2. Record uncovered work durably

Write a per-run generation or equivalent durable intent atomically with transitions needing orchestration, including run creation, step outcomes, hook resumes and takeover of another run's token. Distinguish durable due, delayed, leased, gated and parked coverage per generation. A delayed, gated or parked job covers only its own generation. An independent newer wake must run without redriving an old failure. Record which generation a delivery covered and clear only that generation. A newer wake must survive ACK. Track timers and step sends that still need arming. A hook's existence alone cannot prove suspension.

### 3. Reconcile without flooding

Replace unconditional re-enqueue with a bounded, resumable sweep on explicit start and periodic repair for the commit-to-publish gap. Atomically compare intent and coverage before creating at most one recovery message per uncovered generation. Skip terminal runs, genuinely suspended hooks or future timers with coverage and parked failures. An expired coordinator or lost reply must not strand work. For legacy rows with unknown state use one conservative deduplicated reconciliation.

### 4. Stage rollout and rollback

Document a compatibility phase that writes routing metadata before strict workers rely on it. Backfill from stored runs in bounded pages. Stop old unrestricted consumers before enabling strict routing. Require an explicit mapping or isolated drain for ambiguous historical IDs. For rollback keep pinned workers alive until those runs drain. Never silently map unknown work to the newest build.

## Test plan

- In `test/deployment-recovery.test.ts` use two builds and namespaces, direct handlers and HTTP, pending, running, sleeping, terminal and hook-waiting runs. Prove v2 cannot take v1 jobs including steps, late timers and resumes. Restore v1 and verify progress. Check default shared mode and a synthetic ID with capability absent.
- Reproduce three starts with 30 runs. For fully suspended fixtures expect zero new jobs. For uncovered work expect exactly one per generation across starters. Include legacy records, missing-target startup, repeated start, `skipWorkers` and a new wake after an older generation was parked. Assert the new wake runs and the older record stays parked.
- Use `test/fixtures/worker.mjs` to stop between event commit and enqueue, after dispatch and before coverage is cleared. Race a second wake with first ACK. Restart with no producer and assert bounded repair, no lost work and no recreated terminal run.

## Done criteria

- [ ] A v1/v2 rollout completes on the originating builds. In strict mode missing deployments never execute elsewhere.
- [ ] Three simultaneous starters produce no duplicate recovery generation. The cold-start and commit-gap cases finish without fresh traffic.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 008 in the index.

## STOP conditions

Pause strict activation if the SDK cannot provide a reliable target before run creation or legacy builds cannot be isolated. Keep the capability unset. Pause any recovery optimization that can suppress a legitimate wake. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review every new event type for whether it creates work on this or another run. Keep versioned routing separate from environment-wide auth and quota boundaries.
