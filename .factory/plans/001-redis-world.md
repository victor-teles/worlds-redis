# Plan 001: Ship a Redis World for Workflow SDK v5 that mints spec 10 runs and passes the upstream e2e suite

> **Executor instructions**: Deliver the stated outcome within scope. Adapt routine
> implementation details to current code, preserve the listed contracts, and run
> the relevant acceptance checks. Fix task-caused failures and recheck affected
> behavior. Escalate only the material conditions below. Update the plan's status
> in `.factory/plans/README.md` unless the coordinator owns that index.
>
> **Drift check**: This repository had no commits when the plan was written, so
> there is no SHA to diff against. Run `git status --short` and `ls -A`: anything
> other than `.git/` and `.factory/` is drift to reconcile before starting. For the
> upstream contract, the drift check is the pinned upstream SHA below: if you use a
> different upstream revision, re-verify every `UP/…:line` citation you rely on.

## Status

- **Priority**: P1
- **Effort**: L (eight milestones; each ends at a runnable gate)
- **Risk**: HIGH (large external contract; correctness lives in Lua scripts and a distributed queue)
- **Depends on**: none
- **Category**: direction
- **Planned at**: no commits yet (empty repository, branch `main`), 2026-12-06

## Why this matters

The Workflow SDK runs on any backend that implements its `World` interface
(storage + queue + streamer). No Redis World supports the v5 single-orchestrator
protocol (spec 9) or rate limits (spec 10, which is spec 9 plus
`experimental_rateLimit()`): the three older community Redis Worlds are on the
4.x contract, and the only v5 one (`@brickkit/redis-world`) mints spec 8.
Upstream also disabled its community-World e2e lane, so nothing proves any of
them against the real suite. This plan builds a new Redis World that creates
spec 10 runs by default, as the first-party Worlds do, keeps spec 9 and spec 8
selectable with `WORKFLOW_SPEC_VERSION`, and passes the same upstream end-to-end
suite the first-party Postgres World passes, run from this repository's own
harness.

## Current state

### This repository

Empty: `.git/` only, no commits, no tooling, no conventions to match. Everything
below is created by this plan. Local machine at planning time: Node v24.14.0,
pnpm 11.28.11 (via corepack), Docker 29.8.2, `redis-server` 8.8.0.

### Upstream reference (the contract)

The normative source is `github.com/vercel/workflow` at commit
`5382eb33794c83aafd5fb1131aa88558b7167cf1` (2026-12-04). Clone it once; this plan
writes `UP/` for that checkout's root:

```bash
git clone https://github.com/vercel/workflow.git .e2e/upstream
git -C .e2e/upstream checkout 5382eb33794c83aafd5fb1131aa88558b7167cf1
```

Read these before writing code, in this order. They are long; the rest of this
plan summarises what they require but does not replace them.

| File | What it is |
|---|---|
| `UP/docs/content/worlds/v5/building-a-world.mdx` | Public World contract (767 lines) |
| `UP/packages/core/src/runtime/spec9/README.md` | Spec 9 reference. Sections "World contract changes" (770), "The dedupe contract" (792), "Implementing spec 9 in a World" (814–932), "Coalescing and re-runs" (1009), "`{ timeoutSeconds }` by run spec" (1029), "Handoffs" (1042), "Attempt accounting" (1086), "world-local and world-postgres" (1140) |
| `UP/packages/world/src/interfaces.ts` | `World`, `Storage`, `Streamer`, `WorldCapabilities` types and doc contracts |
| `UP/packages/world/src/events.ts`, `queue.ts`, `spec-version.ts`, `slot-identity.ts`, `start-hook.ts`, `hooks.ts`, `recovery.ts` | Schemas and helpers a World must use |
| `UP/skills/migrating-world-v4-to-v5/SKILL.md` | Checklist of v5 obligations that are easy to miss |
| `UP/packages/world-local/src/storage/events-storage.ts` (1843 lines) | Closest behavioural model for storage: one critical section per write, explicit `seq`/`seqInBand` counters |
| `UP/packages/world-postgres/src/storage.ts`, `start-hook.ts`, `run-lease.ts`, `queue.ts` | Model for durable multi-process state (token claims, run delivery lease, deferred messages) |
| `UP/packages/world-local/src/queue.ts` (1285 lines) | Model for the delivery loop, `createQueueHandler` (1120–1227), counters, coalescing gate |
| `UP/packages/world-local/src/streamer.ts` (399 lines) | Model for the streamer |
| `UP/packages/world/src/rate-limits.ts` | The rate-limit algorithm and its constants: `decideRateLimit`, `decideRateWake`, `rateGraceMs`, `rateLimitIntervalUs`, `rateLimitToleranceUs`, `validateRateLimitCall`, `assertRateLimitKeyAllowed` |
| `UP/packages/world/src/interfaces.ts:828-864` (`WorldCapabilities.rateLimits`) and `UP/packages/core/src/runtime/spec9/README.md:1661-1685` | The rate-limit contract a World signs by declaring `rateLimits` |
| `UP/packages/world-postgres/src/storage.ts:494-747, 2388-2408, 3999-4110` | Reference implementation: `reserveRateSlot`, `acquireRateSlot`, the refusals and their order |
| `UP/packages/world-postgres/test/rate-limits.test.ts` (640 lines, 25 cases) | The cases Step 7 ports |

Published versions that match the pinned SHA exactly (verified with `npm view`):
`workflow` 5.9.0, `@workflow/core` 5.9.0, `@workflow/world` 5.4.2,
`@workflow/errors` 5.2.2, `@workflow/utils` 5.2.0, `@workflow/world-testing`
5.1.9, `@workflow/world-postgres` 5.5.3, `@workflow/world-local` 5.6.2.
`ioredis` latest is 6.1.1 (Node >= 20).

### Facts verified during planning that shape the design

1. **Spec versions** (`UP/packages/world/src/spec-version.ts:274-315`).
   `mintedSpecVersion(process.env, { inBandFence: true, rateLimits: true })`
   returns **10**, which is what the first-party Worlds mint. With
   `inBandFence` alone it returns 9; with no options it never returns 9 or 10.
   `WORKFLOW_SPEC_VERSION=9` and `=8` select those versions on a World that
   declares both, so **the full spec 9 and spec 8 contracts stay in scope**.
   `WORKFLOW_SPEC_VERSION=10` on a World without `rateLimits` falls back to 9
   with a warning. A spec 10 run is a spec 9 run that may hold rate events;
   everything spec 9 requires applies to it. **Read every "spec 9" rule in
   this plan as "spec 9 or later"**, and test with `>= 9`, never `=== 9`.
2. **Upstream runs no e2e for external Worlds.** `UP/.github/workflows/e2e-community-world.yml:55`
   is `if: false`, and so are `getCommunityWorldsMatrix` and `e2e-community` in
   `UP/.github/workflows/tests.yml` (1859–1898). The model to replicate is the
   `e2e-local-postgres` job (`tests.yml:1366-1519`).
3. **The CLI requires a named `createWorld` export**
   (`UP/packages/cli/src/lib/inspect/setup.ts:160-186`). The docs' "export a
   default World instance" would break `workflow inspect`, which dozens of e2e
   tests shell out to.
4. **Nothing calls `world.start()` for an external World.** Its only callers are
   `@workflow/vitest`, `@workflow/nest` and the `world-testing` server; the
   workbench start hooks are hard-coded to the Postgres package name. The
   Postgres World works because `queue()` lazily and idempotently starts its
   consumers in whichever process enqueues (`UP/packages/world-postgres/src/queue.ts:1103-1130, 1171`).
   That includes the e2e test-runner process and CLI child processes.
5. **The World is loaded in three kinds of process** in e2e: the app server, the
   vitest runner (which calls `start()`, `resumeHook()`, `world.runs.get`,
   `events.list`, `streams.getChunks` directly) and CLI children. The runner
   sets `WORKFLOW_LOCAL_BASE_URL` to the app URL (`UP/packages/core/e2e/utils.ts:895-926`).
6. **`capabilities.hookRetention.active` is effectively required**: the e2e test
   `hookMinRetentionWorkflow` (`UP/packages/core/e2e/e2e.test.ts:2960`) is not
   gated on it.
7. **Capability gates in e2e**: start-hook tests skip without
   `atomicStartHook` (or fail if `WORKFLOW_E2E_EXPECT_START_HOOK=1`,
   `e2e.test.ts:3155-3164`); force-claim tests use a live probe (3097–3136).
   The six `experimental_rateLimit` tests (1274–1472) run only when the
   runner's World reports `specVersion >= 10` and `capabilities.rateLimits ===
   true` (`runsSupportRateLimits`, 552–558), and skip otherwise. The seventh,
   "fails a run created below spec 10" (1478), runs only when the World
   reports a spec below 9, so only in the spec 8 lane. The test "stamps the
   spec version the lane runs at" (796) compares the stored run against
   `mintedSpecVersion` computed from this World's own capabilities and the
   lane's `WORKFLOW_SPEC_VERSION`.
8. **Conformance suites ship on npm.** `@workflow/world@5.4.2` exports
   `./*` → `./dist/*`, and its tarball contains
   `dist/test-support/in-band-fence-conformance.js` and
   `atomic-start-hook-conformance.js` (they import `vitest`, which the consumer
   supplies). `@workflow/world-testing@5.1.9` ships a prebuilt
   `.well-known/workflow/v1/flow.mjs`, so `createTestSuite()` needs no `wf build`.
9. **`createQueueHandler` in the Postgres World is the Local World's**
   (`world-postgres/src/queue.ts:323-330`). It embeds a Local World instance for
   it. This plan does not do that (decision D5).
10. **Redis Lua scripts do not roll back.** A script that errors midway keeps
    every write it already made. This is a Redis property, not an upstream
    fact, and it is the single most important implementation rule below.
11. **Rate limits have no conformance suite.** `@workflow/world`'s
    `test-support` holds only the fence and start-hook suites. The algorithm
    is exported from `@workflow/world` (`decideRateLimit`, `decideRateWake`,
    `rateGraceMs`, `rateLateAdmitMaxMs`, `rateLimitIntervalUs`,
    `rateLimitToleranceUs`, `validateRateLimitCall`,
    `assertRateLimitKeyAllowed`, `MAX_RATE_WAIT_MS`, `RATE_MAX_LATE_WAKES` and
    the `RATE_GRACE_*` constants; `UP/packages/world/src/index.ts:135-155`),
    and the behaviour is pinned by each first-party World's own test file.
12. **First-party Worlds decide time-dependent storage rules from the Node
    process clock** (`Date.now()`), and their tests drive it with
    `vi.useFakeTimers({ toFake: ['Date'] })` and `vi.setSystemTime(…)`
    (`UP/packages/world-postgres/test/rate-limits.test.ts`,
    `UP/packages/world-local/src/storage/atomic-start-hook.test.ts:66-76`).
    A rate call's grace window is 5 to 240 seconds, so these cases cannot be
    tested by waiting in real time.
13. **The queue needs nothing new for rate limits.** A waiting rate call is
    woken by an ordinary delayed message with an idempotency key, the same as
    a sleep (`spec9/README.md:1673-1679`).

### Vocabulary (use these names in code and comments)

- **Slot**: an event's dense, 1-based position in its run's log. Event id =
  `slotToEventId(slot)` = `evnt_` + slot zero-padded to 26 digits.
- **`seq` / `seqInBand`**: per-run counters. `seq` is the highest slot allocated;
  `seqInBand` counts slots allocated to in-band writes. A new run has `seq = 1`,
  `seqInBand = IN_BAND_SEQ_AT_RUN_CREATION` (1).
- **In-band write**: `events.create(…, { inBand: true, expectedSeqInBand })`,
  made by the run's orchestrator. Everything else is **out-of-band**.
- **Fence**: refusing an in-band write whose `expectedSeqInBand` is stale.
- **Orchestrator message / step message**: queue payloads without / with `stepId`.
- **Run gate**: the queue's per-run lock that serialises spec 9 orchestrator deliveries.
- **Handoff**: a spec 9 handler result `{ timeoutSeconds: 0 }`.
- **Coalesce**: acknowledging a wake that arrives while the run gate is held, and
  re-running the holder's handler once instead.
- **Resilient start**: a `run_started` that creates a run whose `run_created` was lost.
- **Start hook**: the hook `startHookId(runId)` created atomically with a run by `start({ hook })`.
- **Rate call**: one `experimental_rateLimit()` call, identified by one
  `rate_<ulid>` correlation id.
- **Rate slot**: the instant a rate call may go ahead (`acquireAt`). Not a log
  slot; always write "rate slot" or "log slot" where both could be meant.
- **Rate key**: the caller's string that names a shared limit. One key, one
  `tat`, shared by every run under the same key prefix.
- **`tat`**: a rate key's theoretical arrival time, in microseconds: the
  earliest instant the key's next call could go ahead with no burst.
- **Late wake**: a `rate_acquired` written after its rate slot plus its grace.
- **World clock**: the time the World decides by (decision D10).

## Decisions

Resolved here so the executor does not have to. D1–D4 were decided by the owner
on 2026-12-06; raise them, do not silently change them.

| # | Decision | Why |
|---|---|---|
| D1 | **Target spec 10**: declare `inBandFence` and `rateLimits`, and mint with `mintedSpecVersion(process.env, { inBandFence: true, rateLimits: true })`. | Owner decision (2026-12-06), replacing the earlier spec 9 target. It is what the first-party Worlds mint, and it makes the six `experimental_rateLimit` e2e tests run instead of skip. |
| D2 | **Package name `better-world-redis`** (unscoped). Keep it in one place (`package.json`). Its availability on npm was not checked during planning; publishing is out of scope, and the name is not needed on the registry for any step here (e2e installs a local tarball). | Owner decision. Renaming later is one field. |
| D3 | **`queueAuthMode: 'loopback'`**, with the key stored in Redis. | Owner-confirmed. Secure by default and required from SDK v6. `'skip'` (the Postgres choice) leaves the flow route open to anyone who can reach it. Operators keep `WORKFLOW_QUEUE_AUTH=off`. |
| D4 | **Single-primary Redis only** (standalone, Sentinel, or a managed non-cluster endpoint), Redis >= 7.0. Redis Cluster is out of scope. | Owner-confirmed. Hook tokens, run indexes and the queue are cross-run keys; one Lua script must touch them atomically with per-run keys. Per-run keys still carry a `{runId}` hash tag so Cluster stays possible later. |
| D5 | Own `createQueueHandler`; **no runtime dependency on `@workflow/world-local`**. | Avoids pulling the Local World's filesystem/SQLite surface into a Redis package, and the `world-testing` suite asserts a non-local World creates no Local data directory. |
| D6 | **`ioredis` ^6** as the client. | `defineCommand`/`scripts` (EVALSHA), automatic `*Buffer` variants for binary replies, `duplicate()` for the subscriber connection. |
| D7 | Payload bytes are **CBOR (`cbor-x`), encoded in Node**; Lua never decodes a payload. | Lua has no CBOR. Everything Lua must read or mutate is a plain hash field. |
| D8 | Capabilities at completion: `inBandFence`, `rateLimits`, `maxConcurrency`, `hookRetention`, `atomicStartHook`, `hookResumeDedup`, `hookForceClaim`, `dynamicWorkflowCode`. | The Postgres set minus `invoke` and `deploymentAffinity`. Each flag is set only in the step that implements it (capabilities fail closed). |
| D9 | Optional surface implemented: `runs.waitForTerminalStatus`, `runs.getMany`, `experimental_snapshots`. Not implemented: `createBatch` (so `rateEventsInBatch` stays undeclared, as in the Postgres World), `queueBatch`, `invoke`, `experimental_hold`, `createWriteSession`, `events.subscribe`, `cancelMany`, `deleteDataMany`, `$retention: 0` purge, `analytics`, `getEncryptionKeyForRun`, `createRunId`. | The first group is cheap and used by e2e lanes. The second group is unused by `UP/packages/core/e2e` (grep-verified) and omitted by at least one first-party World. |
| D10 | **The World clock for storage is the calling process's `Date.now()`**, passed to every storage script as `nowMs`. Storage scripts never call Redis `TIME`. Queue scripts do use Redis `TIME`. | Fact 12: it is what both first-party Worlds do, and it is the only way the rate-limit cases and the start-hook conformance suite (`advanceClock`) can be driven. Queue leases need one clock across processes, and their tests run in real time. Cost: hosts must keep synchronised clocks, as with the Postgres World. Skew moves a rate slot by the skew; it cannot put two calls in one slot, because `tat` only moves forward. |

## Commands you will need

Created by Step 1 in this repository (they do not exist yet):

| Purpose | Command | Expected on success |
|---|---|---|
| Install | `pnpm install` | exit 0 |
| Build | `pnpm build` | exit 0, `dist/index.js` and `dist/index.d.ts` exist |
| Typecheck | `pnpm typecheck` | exit 0 |
| Lint/format | `pnpm lint` | exit 0 |
| Unit + conformance | `pnpm test` | all pass (starts or reuses a Redis) |
| One test file | `pnpm vitest run test/<file>.test.ts` | all pass |
| Upstream e2e | `pnpm e2e -- --app nextjs-turbopack --vm node` | exit 0, 0 failed |

Upstream commands (verified by reading `UP/package.json`, `UP/lat.md/testing.md`,
`UP/.github/workflows/tests.yml`; not executed during planning):

| Purpose | Command (cwd `UP/`) |
|---|---|
| Install | `pnpm install` (Node ^24, pnpm 11.28.11, `engineStrict: true`) |
| Build packages | `pnpm turbo run build --filter='!./workbench/*'` |
| Build a workbench app | `APP_NAME=<app> pnpm vitest run packages/core/e2e/local-build.test.ts` |
| e2e suite | `pnpm run test:e2e` = `vitest run packages/core/e2e/e2e.test.ts packages/core/e2e/e2e-agent.test.ts packages/core/e2e/e2e-dynamic-workflow.test.ts` |
| Dev-mode suite | `pnpm vitest run packages/core/e2e/dev.test.ts` |

## Implementation rules relevant to this plan

### Contract rules (each one is a test)

**Event log**

1. Every event id is `slotToEventId(slot)`. Slots are dense from 1 per run. The
   slot is allocated in the same atomic operation that stores the event. A
   refused or failed write consumes no slot.
2. `events.create` persists the event and applies the entity change atomically,
   and returns the event plus the affected entity.
3. **Bump and report.** A write never fails because `eventCount + 1` is taken.
   Commit at `seq + 1`. If `params.eventCount` is set and the committed slot is
   above `eventCount + 1`, return the events in slots `eventCount + 1 ..
   committedSlot - 1` as `events` (with `cursor` and `hasMore`; all three or none).
4. If `params.sinceCursor` is a string, return instead every event after that
   cursor, including the one just written, with `events.list` cursor semantics.
   The delta wins over the skipped report and over the `run_started` preload.
   A `hook_conflict` committed in place of `hook_created` must return it too
   (`UP/packages/world/src/events.ts:1178-1186`; the Postgres World does not —
   follow the Local World).
5. The event returned from `create` must equal what `events.list` returns for
   that slot: same `createdAt`, same data. Build both through one decode function.
6. `resolveData`: only `'none'` trims; treat every other value as `'all'`
   (`'skip-step-inputs'` included). Use `stripEventDataRefs` and
   `entityResolveData` from `@workflow/world`. `'none'` keeps metadata such as
   `stepName`, `attempt`, `inline`, `creatorMessageId`.
7. Payloads come back as plain `Uint8Array`, never `Buffer`.

**In-band fence (spec 9)**

8. Decide the fence before anything else. On `inBand: true` with
   `expectedSeqInBand !== seqInBand`: throw `InBandSupersededError` (from
   `@workflow/errors`, carrying `{ seq, seqInBand }`), write nothing.
9. `inBand: true` without a valid `expectedSeqInBand` (non-negative safe integer):
   `WorkflowWorldError` with `status: 400`; its `name` must be `'WorkflowWorldError'`.
10. An accepted in-band write advances `seq` and `seqInBand` by the slots it
    appended (0 for a write that appends nothing, e.g. `run_started` on a running run).
    Out-of-band writes advance `seq` only and are never refused by the fence.
11. `run_created` is never fenced and counts as in-band.
12. An in-band write's `createdAt` is `params.occurredAt` when valid. Otherwise
    it is the World clock (`nowMs`, D10).
13. On a run with `specVersion >= 9`, an out-of-band `wait_completed` is refused:
    `WorkflowWorldError` `{ status: 409, code: 'wait-completion-in-band-only' }`.
14. `events.list` returns `snapshot: { seq, seqInBand }` on every page, read
    before the page is read.

**Lifecycle rules** (errors are classes from `@workflow/errors`; they match by `name`)

| Event | Rules |
|---|---|
| `run_created` | `runId` null/`''` → mint `wrun_<ulid>`. A client id must pass `validateUlidTimestamp(runId, 'wrun_')`. Run exists → `EntityConflictError`. Stores the event at slot 1; `status: 'pending'`. Stored `eventData` omits `dynamicWorkflowCode`; `startHook` gains `hookId`. |
| `run_started` | Already `running` → resolve with `{ run }`, append nothing. Terminal → `RunExpiredError`. Missing run with `deploymentId`, `workflowName` and `input` in `eventData` → resilient start: create the run, then start it (the Postgres World writes a synthetic `run_created` at slot 1 and `run_started` at slot 2; mirror that unless the conformance suite disagrees). Missing otherwise → `WorkflowRunNotFoundError`. Result preloads the full log as `events` unless `params.skipPreload`. |
| `run_completed` / `run_failed` / `run_cancelled` | Terminal already → `EntityConflictError`, except `run_cancelled` on a cancelled run (append and return). Missing → `WorkflowRunNotFoundError`. On success: delete the run's waits and every hook whose `tokenRetentionUntil` is absent or past, freeing those tokens. `run_cancelled` from `pending` is allowed. |
| `step_created`, `wait_created`, `hook_created`, workflow-writer `attr_set` | Exactly once per `(runId, correlationId, type)`; a repeat → `EntityConflictError`. Refused on a terminal run (`EntityConflictError`). |
| `step_started` | Terminal run → `RunExpiredError` (even if the step row reads `running`). Terminal step → `EntityConflictError`. `retryAfter` in the future → `TooEarlyError` with `retryAfter` in seconds. Increments `attempt`. Lazy form (carries `stepName` + `input`, no step yet) creates the step and returns `stepCreated: true`; on a spec <= 8 run it also writes a synthetic `step_created` first and strips `input` from the stored `step_started`; on spec >= 9 it stores the one event with its `input`. |
| `step_completed` / `step_failed` | Accepted on a terminal run. Terminal step → `EntityConflictError`. |
| `step_retrying` | Sets the step back to `pending` with `retryAfter`. Refused on a terminal run. |
| `wait_completed` | Rule 13. Accepted on a terminal run. Already completed → `EntityConflictError`. |
| `hook_created` | Token must be free among live hooks and retained tokens. Held by another run → commit a **`hook_conflict` event** (`eventData: { token, conflictingRunId }`, same `correlationId`) and return it with `hook: undefined`; this is not an error. `tokenRetentionUntil` beyond the retention limit → 400. `correlationId === startHookId(runId)` → 400. |
| `hook_received` | Terminal run → `RunExpiredError`. Hook gone → `HookNotFoundError`, or `HookForceClaimedError` if it was force-claimed. Start hook accepted while the run is `pending`. |
| `hook_disposed` | Deletes the hook and frees its token immediately, retention or not. Allowed on a terminal run. Already gone → `EntityConflictError`. |
| `attr_set` / `experimentalSetAttributes` | `validateAttributeChanges` from `@workflow/world`; merge with `null` deleting; `attr_set` refused on a terminal run. |
| `rate_created` / `rate_acquired` / `rate_failed` | Rules 25–33. Until Step 7 declares `rateLimits`, refuse all three with a 400. |
| any | Run `specVersion` above `SPEC_VERSION_MAX_SUPPORTED` → `RunNotSupportedError`. |

**Queue**

15. At-least-once delivery. `meta.messageId` and `meta.createdAt` are stable across
    every redelivery. `meta.deliveryCount` is 1 only on a true first delivery and
    increases on every redelivery of any cause. `meta.attempt` = `deliveryCount`
    minus handoffs minus coalesced re-runs.
16. Honour `delaySeconds`. No delivery deadline by default (a delivery runs inline
    steps before it responds).
17. Handler result. Test with `typeof result?.timeoutSeconds === 'number'`.

    | Result | Spec 9 orchestrator message | Step message, or spec <= 8 / unstamped |
    |---|---|---|
    | `timeoutSeconds: n > 0` | Same message again after ~n s; counts toward `attempt`; the run gate is released meanwhile | Same message again after ~n s |
    | `timeoutSeconds: 0` | Handoff: same message at once, not counted in `attempt`, ahead of the run's waiting messages | Continue at once |
    | non-finite | Not a handoff. `Response.json` turns `Infinity` into `null`; handle it explicitly (upstream Worlds get this wrong) | — |
    | anything else | Acknowledge | Acknowledge |
    | handler throws / non-2xx | Retry the same message with backoff | Same |

18. **Run gate.** At most one orchestrator delivery per spec 9 run is in flight
    across all processes. Decide with `singleOrchestratorRunIdOf(payload)` from
    `@workflow/world`. Never gate step messages, health checks, intermediate wait
    hops, spec <= 8 or unstamped messages.
19. **Coalescing.** A wake that finds the gate held and carries none of
    `runInput`, `hookInput`, `invoke` is acknowledged and recorded as one pending
    wake on the gate. When the holder's handler acknowledges, re-run it (same
    `messageId`, same `attempt`, `deliveryCount + 1`, same
    `invocationStartedAt`), at most 32 times. Messages that cannot be coalesced
    wait behind the gate and are delivered later with their own `messageId`.
    Hook-resume timing rides the re-run (`UP/packages/world-postgres/src/queue.ts:1264-1284`).
20. **Idempotency keys.** While a message lives (delayed, in flight, or backing
    off) a second send with its key creates nothing and does not reset its
    attempts or schedule. Keep a failing step message redelivering for at least
    `QUEUE_MIN_STEP_REDELIVERY_SPAN_MS`; prove the backoff schedule satisfies it
    with a unit test over the schedule.
21. `queue()` starts the consumers lazily and idempotently (fact 4). Never throw
    from `queue()` because no delivery target is resolvable; defer consuming instead.

**Streamer**

22. One total order per stream shared by `get` and `getChunks`; chunk index is
    0-based. `close` marks end of stream; `get` ends at it. `getInfo` returns
    `{ tailIndex: count - 1, done }` (`-1` when empty). Negative `startIndex`
    counts from the end, clamped to 0.
23. `get` on a stream that has no chunks yet waits; it does not fail. The queue
    health check depends on this, under a run id that has no run
    (`UP/packages/core/src/runtime/helpers.ts:202-265, 450-510`).
24. Streams are addressed by name on read; `runId` is used only by `list(runId)`
    (both first-party Worlds ignore `runId` in `get`, `getChunks`, `getInfo`).

**Rate limits (spec 10)**

The runtime never decides a rate slot. It sends a request event and the World
commits a different event **in place of the request**, in the same atomic
operation that reserves the slot. The algorithm is GCRA.

25. **Order of checks**, all before the first write: request type is
    `rate_failed`: 400 at once, whatever the run's state (a client never
    writes it) → the fence (rule 8) → run missing: `WorkflowRunNotFoundError`
    → run terminal: `EntityConflictError` → run `specVersion < 10`: 400 →
    write not in-band: 400 → the per-type checks of rule 26 or 29. All 400s
    are `WorkflowWorldError` with `status: 400`. Copy the message texts from
    `UP/packages/world-postgres/src/storage.ts` (lines 555, 659, 682, 699, 705,
    1697, 2396, 2402, 4040, 4060): the upstream cases match on them.
26. **`rate_created` request.** `eventData`: `key`, `limit`, `periodMs`,
    optional `burst`, `expiresAt`, optional `creatorMessageId`, optional
    `allowReservedKey`. Refuse, in this order: the correlation id already has
    any event in this run → `EntityConflictError`; `key` starts with `$`
    without `allowReservedKey: true` → 400 (`assertRateLimitKeyAllowed`);
    `validateRateLimitCall` rejects the call, with `burst` as sent → 400 with
    its message; `expiresAt` is not a valid date → 400.
27. **Reserve.** With `nowUs = nowMs * 1000`, `T = rateLimitIntervalUs(call)`,
    `τ = rateLimitToleranceUs(call)`, `expiresAtMs = min(requested, nowMs +
    MAX_RATE_WAIT_MS)` and the key's stored `tat` (absent on an idle key), the
    decision is `decideRateLimit({ tatUs, intervalUs: T, toleranceUs: τ, nowUs,
    deadlineUs: expiresAtMs * 1000 })`:

    | Decision | Stored `tat` | Committed event |
    |---|---|---|
    | `deadline_exceeded` | unchanged | `rate_failed` with `reason: 'max_wait'`, `acquireAt = ceil(wouldAcquireAtUs / 1000)` |
    | `reserved`, `acquireAtUs <= nowUs` | `decision.tatUs` | `rate_acquired` with `acquireAt = min(floor(acquireAtUs / 1000), createdAt)` |
    | `reserved`, later | `decision.tatUs` | `rate_created` with `acquireAt = ceil(acquireAtUs / 1000)` and the request's `creatorMessageId` |

    `createdAt` is the committed event's own (rule 12). The rounding matters:
    an in-place `rate_acquired` is never after its event, and a waiting call
    never wakes before its slot.
28. **Committed `eventData`** is built by the World, never copied from the
    request: `key`, `limit`, `periodMs`, `burst` only when greater than 1,
    `expiresAt` (capped, as recorded), `lateWakes` only when greater than 0,
    `acquireAt`, plus `reason` on `rate_failed`, `creatorMessageId` on
    `rate_created`, `createdSlot` on a `rate_acquired` that followed a wait.
    `allowReservedKey` is never stored. `expiresAt` and `acquireAt` come back
    as `Date` from `create`, `get` and `list` alike (rule 5).
29. **`rate_acquired` request** (the wake after a wait). `eventData.createdSlot`
    must be a positive safe integer, else 400. Then, in this order: the event
    in that log slot is not a `rate_created` of the same correlation id with an
    `acquireAt` → `EntityConflictError`; the correlation id has any event in a
    later log slot (acquired, failed, or reserved again) → `EntityConflictError`;
    `nowMs` is before the recorded `acquireAt` → `TooEarlyError` with
    `retryAfter = ceil((acquireAt - nowMs) / 1000)` seconds.
30. **Wake decision.** `decideRateWake({ acquireAt, nowMs, periodMs, lateWakes,
    expiresAt })` over the recorded `rate_created` (`lateWakes` defaults to 0):

    | Result | Commit |
    |---|---|
    | `acquire`, `acquire_late` | `rate_acquired` with the recorded call, the **recorded** `acquireAt` (never one the request carries) and `createdSlot`; no `lateWakes`, no `creatorMessageId`. `tat` unchanged |
    | `fail` | `rate_failed` with the recorded call, `lateWakes` when greater than 0, `reason: 'max_wait'`, the recorded `acquireAt`. `tat` unchanged |
    | `reserve_again` | Rule 27 again, from the recorded call (its `key`, `limit`, `periodMs`, `burst`, `expiresAt`, `creatorMessageId`) with `lateWakes = min(lateWakes + 1, RATE_MAX_LATE_WAKES)`; commit what it decides |

31. **Clock.** Every rate decision reads the World clock (`nowMs`, D10), never
    `params.occurredAt`. `occurredAt` still sets the committed event's
    `createdAt` (rule 12).
32. **A refused write reserves nothing.** After any refusal in rules 25, 26
    and 29 the key's `tat`, the run's counters and the log are unchanged.
33. **Result and scope.** `create` returns `{ event }` with the committed
    event, whose type may differ from the request's, plus the reports of rules
    3 and 4. There is no rate entity. A committed rate event advances `seq`
    and `seqInBand` by one. A rate key is shared by every run under one key
    prefix `P`; Worlds with different prefixes share nothing.

### Redis and code rules

- **Validate everything, then write.** In every Lua script, all reads, checks
  and error returns come before the first write. After the first write nothing
  may fail. Scripts return a tagged reply (`{ 'ok', … }` / `{ 'err', code, … }`);
  TypeScript maps `err` codes to error classes. Never use `error()` for an
  expected refusal.
- One Lua script call per `events.create`. No `WATCH`/`MULTI` retry loops, no
  read-modify-write from Node for anything the contract calls atomic.
- Lua reads and writes only plain hash fields, sets and sorted sets. Payload
  bytes pass through as opaque `ARGV` values and are stored verbatim.
- **Time.** Storage scripts take `nowMs` as an argument (D10). A Redis key
  expiry is garbage collection only, set with generous slack; no contract
  decision (token liveness, start-hook admission, a rate key being idle) may
  depend on a key having expired.
- **Numbers in Lua.** Lua numbers are doubles. Microsecond values (16 digits)
  are written with `string.format('%.0f', n)`, never `tostring` (which yields
  exponent notation) and never through `cjson` (which is expected to keep 14
  significant digits: enough for a 13-digit millisecond timestamp, not for
  microseconds). A test must prove a millisecond timestamp and a `tat`
  round-trip unchanged.
- **Ported algorithms.** Lua cannot import `@workflow/world`, so
  `decideRateLimit`, `rateGraceMs`, `rateLateAdmitMaxMs` and `decideRateWake`
  are ported to Lua, line for line, in one file. Every constant they use is
  passed in from the `@workflow/world` export as an argument; Lua restates
  none. A parity test compares each port with its JavaScript original.
  `rateLimitIntervalUs`, `rateLimitToleranceUs`, `validateRateLimitCall` and
  `assertRateLimitKeyAllowed` are not ported: Node calls them and passes the
  results.
- Process-wide state (log-once latches, the ULID generator) lives on
  `globalThis` under a versioned `Symbol.for()` key. Connections, timers and
  caches live on the World instance returned by `createWorld()`.
- Parse and validate at the boundary with the zod schemas `@workflow/world`
  exports. Do not restate status vocabularies or constants that it exports.
- Keep the smallest structure that expresses the contract: plain functions and
  typed objects, no plugin registries or config switches without a present need.
  One owner per rule (for example, one function decides whether a hook token is
  live). Comments explain contract constraints, not the next statement.
- Tests hit a real Redis. Do not fake Redis or mock the World's own operations.
  Concurrency tests coordinate with explicit start signals, not sleeps.

## Target design

### Package layout

```
package.json            name, "type": "module", "main": "dist/index.js", "exports", "bin"
tsconfig.json  biome.json  vitest.config.ts  docker-compose.yml  .gitignore
src/
  index.ts              createWorld(config?): World   (named export; also default)
  config.ts             env + options → RedisWorldConfig
  redis.ts              connections, script registration, subscriber
  keys.ts               every key name in one place
  codec.ts              CBOR encode/decode, stored-event and entity decoding
  errors.ts             script error code → @workflow/errors class
  lua/                  *.lua sources + a loader that composes shared preambles
  storage/
    events.ts           create / get / list / listByCorrelationId
    runs.ts  steps.ts  hooks.ts  snapshots.ts
    start-hook.ts       admission (Step 6)
    rate.ts             rate request → script arguments (Step 7)
  queue/
    queue.ts            queue(), lifecycle, lazy start, reenqueue
    worker.ts           claim → deliver → settle loop, lease heartbeat
    handler.ts          createQueueHandler, registerHandler, registerRoute
    delivery.ts         base URL, HTTP transport, auth key
  streamer.ts
test/                   see Test plan
scripts/e2e-upstream.mjs
```

`"main"` is required, not optional: e2e loads the World by absolute directory
path, and CommonJS `require` resolves a directory through `main`, not `exports`.

### Configuration

| Env var | Default | Purpose |
|---|---|---|
| `WORKFLOW_REDIS_URL`, then `REDIS_URL` | `redis://localhost:6379` | Connection |
| `WORKFLOW_REDIS_KEY_PREFIX` | `workflow` | Key namespace (`P` below) |
| `WORKFLOW_REDIS_WORKER_CONCURRENCY` | 50 | In-flight deliveries per process |
| `WORKFLOW_REDIS_POLL_INTERVAL_MS` | 500 | Fallback poll for due messages |
| `WORKFLOW_REDIS_VISIBILITY_TIMEOUT_MS` | 30000 | Delivery lease; heartbeat at one third |
| `WORKFLOW_REDIS_SKIP_WORKERS` | off | `1` = never consume in this process |
| `WORKFLOW_REDIS_DEPLOYMENT_ID` | unset | `getDeploymentId()` returns it, else `'redis'` |
| `WORKFLOW_LOCAL_BASE_URL`, `PORT` | — | Delivery target, as the first-party Worlds read them |
| `WORKFLOW_QUEUE_NAMESPACE`, `WORKFLOW_SPEC_VERSION` | — | Read through `@workflow/world` helpers |

`createWorld(config?)` accepts the same values as options, plus an existing
`ioredis` instance. Do not declare `deploymentAffinity`.

### Keyspace

`P` is the key prefix. Per-run keys carry the `{runId}` hash tag.

| Key | Type | Holds |
|---|---|---|
| `P:{runId}:run` | hash | Run fields: `status`, `name`, `deploymentId`, `specVersion`, `seq`, `seqInBand`, timestamps, `errorCode`, `attributes` (JSON), CBOR blobs `input`, `output`, `error`, `executionContext`, `dynamicWorkflowCode`, `startHook` |
| `P:{runId}:ev` | hash | slot → event meta as JSON written by Lua: type, correlationId, createdAt ms, specVersion, resumeId, and `x` = World-decided `eventData` fields (`conflictingRunId`, `forceClaimedBy`, …). For a rate event `x` is the whole `eventData` (rule 28) with dates as milliseconds, and a `rate_created` also carries `rate = { intervalUs, toleranceUs }` as digit strings, outside `x`, for a later reserve-again |
| `P:{runId}:evd` | hash | slot → CBOR `eventData` exactly as encoded by Node (absent when the event has none, and for every rate event) |
| `P:rate:<key>` | string | The rate key's `tat` in microseconds, as decimal digits. Expires 24 h after `tat` (an elapsed `tat` decides the same as an absent one) |
| `P:{runId}:corr:<correlationId>` | list | Slots for `listByCorrelationId` |
| `P:{runId}:created` | set | `<type>\|<correlationId>` creation dedupe |
| `P:{runId}:step:<stepId>`, `P:{runId}:steps` | hash, zset (lex) | Step entity; step index |
| `P:{runId}:wait:<waitId>`, `P:{runId}:waits` | hash, set | Wait entity; wait index |
| `P:{runId}:hook:<hookId>`, `P:{runId}:hooks` | hash, zset (lex) | Hook entity; per-run hook index |
| `P:{runId}:resume:<resumeId>` | hash | Resume dedupe record (Step 6) |
| `P:{runId}:claimed:<hookId>` | hash | Force-claim tombstone (Step 6) |
| `P:{runId}:snapshot` | string | Snapshot envelope |
| `P:runs`, `P:runs:s:<status>`, `P:runs:n:<workflowName>` | zset (lex) | Run indexes, maintained inside the event scripts |
| `P:hooks`, `P:hook-id:<hookId>` | zset (lex), string | Global hook index; hookId → runId |
| `P:hook-token:<token>` | hash | Token owner: `runId`, `hookId`, `retentionUntil` |
| `P:start-hook:<runId>` | hash + TTL | Start-hook admission decision (Step 6) |
| `P:stream:{<name>}:chunks`, `:meta` | list, hash | Chunks (index = list position); `done`, `runId` |
| `P:{runId}:streams` | set | Stream names for `list(runId)` |
| `P:q:msg:<messageId>` | hash | Message: queue name, body, createdAt, `deliveries`, `handoffs`, `reruns`, idempotency key, headers, gate run id, lease token |
| `P:q:due`, `P:q:inflight` | zset | messageId scored by visible-at ms / lease-expiry ms |
| `P:q:gate:<runId>`, `P:q:gate:<runId>:waiting` | hash, list | Run gate owner + pending wake; non-coalescible waiters |
| `P:q:idem:<key>` | string | Idempotency key → messageId, deleted with the message |
| `P:queue-auth-key` | string | Queue auth key (`SET NX`) |
| Pub/sub `P:wake:q`, `P:wake:run`, `P:wake:stream` | channels | Signals only; every listener rereads state and has a poll fallback |

The event read path is one function: `decodeStoredEvent(runId, slot, meta, data)`
merges `decode(data)` with `meta.x`. `create` returns its result through it using
the meta JSON the script returns, which is what makes rule 5 hold by construction.
For the three rate types it also turns `expiresAt` and `acquireAt` from
milliseconds into `Date`, and it never exposes `meta.rate`.

A token is **live** when its owner's run is not terminal or its
`retentionUntil` is in the future. Expired owners are cleared lazily by the next
script that looks the token up. Exactly one function owns that test in Lua.

### Queue model

- `queue()`: classify the payload in Node (`singleOrchestratorRunIdOf`, step or
  not, coalescible or not) and store the result on the message hash, because Lua
  cannot parse the body. One script: idempotency check, create message, add to
  `P:q:due` at `now + delay`, publish `P:wake:q`.
- **Claim** (one script, up to N messages): return expired `P:q:inflight`
  entries to `due`; take due messages; for a gated message apply rules 18–19
  (take the gate, coalesce, or append to the gate's waiting list); move the rest
  to `inflight` with a fresh lease token and `deliveries + 1`.
- **Settle** (scripts fenced on the lease token; a lost lease must not acknowledge):
  ack (delete message and key, release the gate, move waiters to `due`), retry
  with backoff, reschedule (`timeoutSeconds > 0`), handoff (back to `due` at
  once, gate kept by the same message), heartbeat.
- **Delivery target**, read at each attempt: handler from `registerHandler(prefix)`,
  else `registerRoute(prefix)` path, else `WORKFLOW_FLOW_ROUTE`, on the base URL
  from `WORKFLOW_LOCAL_BASE_URL`, else `http://localhost:$PORT`. The consumer
  loop does not claim while no target is resolvable, or while a loopback target
  refuses a TCP probe. This keeps a CLI process from claiming messages it cannot
  deliver (the Postgres World does the same, `queue.ts:832-900`).
- **Auth**: every delivery carries `QUEUE_AUTH_HEADER` with the key from
  `P:queue-auth-key`, never stored with the message. Every process that creates
  the World registers `setQueueAuthKeySource(id, { current, reload })` from
  `@workflow/utils`; `current()` does no I/O, `reload()` reads Redis and is
  rate-limited. On `isQueueAuthRefusal(response)`: reload the key and retry
  without counting an attempt, a bounded number of times.
- **`close()`**: stop claiming, abort in-flight HTTP deliveries, return their
  messages to `due` immediately, stop the heartbeat, quit connections.
- **`start()`**: start consumers, then
  `reenqueueActiveRuns(runs, queue, label, namespace)` from `@workflow/world`
  without `queueLost` (this queue survives restarts).

## Scope

**In scope** (create; nothing exists yet):

- `package.json`, `pnpm-lock.yaml`, `tsconfig.json`, `biome.json`,
  `vitest.config.ts`, `docker-compose.yml`, `.gitignore`, `.node-version`,
  `README.md`, `LICENSE`
- `src/**`, `test/**`, `scripts/e2e-upstream.mjs`
- `.github/workflows/ci.yml`, `.github/workflows/e2e.yml`
- `.factory/plans/README.md` (status only)

**Out of scope**:

- Anything under `.e2e/` (the upstream checkout). It is gitignored and read-only:
  never patch upstream tests, workbench apps or packages to make a lane pass. A
  test that cannot pass without an upstream change is a STOP condition.
- Opening a pull request against `vercel/workflow` (for `worlds-manifest.json`)
  and publishing to npm. Both need the owner's explicit go-ahead.
- `events.createBatch` and `rateEventsInBatch`, `invoke`, deployment pinning,
  Redis Cluster, zero-retention purge, analytics, encryption (see D4, D9).
- Raising a spec 9 run to spec 10 when its `run_started` is written. Upstream
  allows a backend to do it; this World keeps the stamp the run was created with.
- Compatibility with data written by the other Redis Worlds, and legacy
  spec <= 1 runs or ULID event ids. This World only reads runs it created.

## Git workflow

- The repository has no commits and no remote. Work on `main` only if the owner
  says so; otherwise create `feat/redis-world`.
- Commit only if authorised. If you do, one commit per milestone with a
  conventional message (`feat(storage): …`). Do not push or open a PR unless instructed.

## Steps

Each step ends at a gate. Do not start a step until the previous gate passes.

### Step 1: Scaffold the package and the test harness

Create the files in "Package layout" with empty module bodies and a
`createWorld()` that connects, reports `specVersion: mintedSpecVersion()` (no
options yet, so it reports 8) and no capabilities.

- TypeScript strict, ESM, `tsc` to `dist/` with declarations. `engines.node >= 22.13`.
  `.node-version` 24 to match upstream.
- Dependencies: `@workflow/world`, `@workflow/errors`, `@workflow/utils` (caret
  ranges at the versions listed above), `ioredis`, `cbor-x`, `ulid`, `zod`
  (match the range `@workflow/world` uses). Dev: `@workflow/world-testing`
  5.1.9, `workflow` 5.9.0, `vitest` ^4.1.10, `@biomejs/biome`, `typescript`,
  `@testcontainers/redis`.
- `vitest.config.ts` global setup: use `WORKFLOW_REDIS_URL` when set, else start
  `redis:7-alpine` with testcontainers. Each test file uses a unique
  `WORKFLOW_REDIS_KEY_PREFIX`.
- `.gitignore`: `node_modules`, `dist`, `.e2e`, `*.tgz`.
- Clone upstream to `.e2e/upstream` at the pinned SHA.

**Evidence**: `pnpm install && pnpm build && pnpm typecheck && pnpm lint` exit 0;
a smoke test creates a World, `PING`s, and `close()` leaves no open handles
(vitest exits without `--forceExit`).

### Step 2: Event log core — runs, slots, fence

Implement `keys.ts`, `codec.ts`, the Lua loader, and the scripts for
`run_created`, `run_started` (including resilient start), `run_completed`,
`run_failed`, `run_cancelled`, plus a generic "append with fence" preamble every
later script reuses. Implement `events.get`, `events.list` (ascending and
descending, exclusive cursor = raw event id, `snapshot`, no `limit` = up to
`getMaxEventsForRun()`), rules 1–14, `runs.get`, `runs.getMany`, `runs.list`
(status single or array, `[]` matches nothing, `workflowName`, default
descending by run id, cursor = run id).

Then set `capabilities.inBandFence: true` and compute `specVersion` from the
capabilities object itself, so the two can never disagree:
`mintedSpecVersion(process.env, { inBandFence: capabilities.inBandFence === true, rateLimits: capabilities.rateLimits === true })`.
At this step that reports 9; Step 7 raises it to 10 by setting one flag.

**Evidence**:
`test/in-band-fence.test.ts` calls `inBandFenceConformance` from
`@workflow/world/test-support/in-band-fence-conformance.js` — all 14 tests pass.
Model the call on `UP/packages/world-postgres/test/in-band-fence.test.ts:74-82`
(`secondEvents` from a second World instance, `concurrentWriters: 12`,
`newRunId: () => \`wrun_${ulid()}\``). Own tests pass for: dense slots under 50
concurrent out-of-band writers; a refused write leaves `seq`, `seqInBand` and
every entity unchanged; skipped-events report; `sinceCursor` delta; create
result equals the listed event; `Uint8Array` round trip; with
`WORKFLOW_SPEC_VERSION=9` the World reports `specVersion` 9 and with `=8` it
reports 8 (pin the variable in these two assertions: the unpinned default
changes in Step 7).

### Step 3: Steps, waits, hooks, attributes, remaining reads

Implement the rest of the lifecycle table except start-hook admission, force
claim and `resumeId` dedupe: step and wait events with the spec 8 / spec 9
difference for lazy `step_started`; `hook_created` with token claim,
`hook_conflict`, retention limit (30 days, the Postgres default);
`hook_received`; `hook_disposed`; terminal cleanup; `attr_set` and
`runs.experimentalSetAttributes`; `listByCorrelationId` (run-scoped, default
limit 100, descending + `limit: 1` + `resolveData: 'none'` must work);
`steps.get/list`, `hooks.get/getByToken/list` (filter to live hooks);
`runs.waitForTerminalStatus` (reread on `P:wake:run`, at most 1 s between
rereads, timeout is a normal return); `experimental_snapshots` (use
`encodeSnapshotEnvelope` / `decodeSnapshotEnvelope`; `delete` idempotent).

Set `capabilities.hookRetention: { active: true }`.

Refuse `rate_created`, `rate_acquired` and `rate_failed` with a 400 for now: a
World that does not declare `rateLimits` must refuse every rate event.

**Evidence**: own tests, one per table row and per error class, each asserting
both the thrown class and that the log length and entity are unchanged after a
refusal. Port the cases (not the SQL) from
`UP/packages/world-postgres/test/hook-token-claim.test.ts`, `run-creation.test.ts`,
`spec8-step-dedupe.test.ts`, `run-status-wait.test.ts`. Concurrency tests: N
runs racing for one token → exactly one `hook_created`, N−1 `hook_conflict`.

### Step 4: Streamer

Implement `streams.write`, `writeMulti`, `close`, `get`, `getChunks`, `getInfo`,
`list` per rules 22–24. Appends are one script (`RPUSH` + register the name +
publish). A write after `close` is dropped; a second `close` is a no-op.
`get` returns a pull-based `ReadableStream`: read a batch from the current
index, and when caught up wait for `P:wake:stream` or a 1 s poll, whichever
first; `cancel()` detaches. `getChunks`: default limit 100, max 1000, opaque
cursor, `done` true once closed.

**Evidence**: own tests for: live reader sees the same order `getChunks` pages
return, under 8 concurrent writers; `get` opened before the first write receives
it; negative and past-the-end `startIndex`; cancel-and-resume with `get(…, N)`
has no gap or repeat; `a..e, close, e, close` reads back exactly `a..e` with
`{ tailIndex: 4, done: true }`. Source cases:
`UP/packages/world-postgres/test/stream-concurrent-writers.test.ts`,
`stream-post-eof-duplicates.test.ts`, `stream-offset.test.ts`.

### Step 5: Queue

Implement the queue model above and rules 15–21: `getDeploymentId`,
`queueAuthMode: 'loopback'`, `queue`, `createQueueHandler` (refuse a queue name
outside its prefix with 400; map results per rule 17; 500 on throw),
`registerHandler`, `registerRoute`, worker loop, lease heartbeat, lazy start,
`start`, `close`. Read `UP/packages/world-local/src/queue.ts:715-1227` and
`UP/packages/world-postgres/src/run-lease.ts` first. Set
`capabilities.maxConcurrency: true`.

**Evidence**:

- Own tests, with an in-process `registerHandler` and with a real HTTP server:
  delayed delivery; retry after a throw; redelivery with `deliveryCount: 2`
  after the consuming World is closed mid-delivery and after its lease expires
  (short visibility timeout); a lost lease cannot acknowledge; idempotency key
  in each message state; counters for reschedule / handoff / coalesced re-run;
  one held delivery plus three wakes gives exactly two handler calls; a step
  message and a spec 8 orchestrator message are never gated; a `runInput`
  message waits and is delivered with its own `messageId`; two World instances
  consuming the same Redis never overlap on one run; forged request without the
  key gets the runtime's 401. Port cases from
  `UP/packages/world-postgres/test/queue-spec9-delivery.test.ts`,
  `queue-dedupe.test.ts`, `queue-lease.test.ts`, `queue-http.test.ts`.
- `test/spec8.test.ts`: sets `WORKFLOW_SPEC_VERSION=8`, calls
  `createTestSuite('./dist/index.js')` from `@workflow/world-testing` — all pass.
- `test/spec9.test.ts`: sets `WORKFLOW_SPEC_VERSION=9`; asserts a completed run
  has `specVersion === 9`, then `createTestSuite('./dist/index.js')` — all pass.
  Model both on `UP/packages/world-postgres/test/spec.test.ts` and
  `spec10.test.ts`, restoring the variable afterwards as they do.
  With `'loopback'`, the suite's three key-checked tests must run, not skip, and
  its "creates no … Local data directory" test must pass.

### Step 6: Start hook, resume dedupe, force claim, dynamic code

Implement, each behind its capability flag, set when its tests pass:

- `atomicStartHook`: the contract in `UP/packages/world/src/start-hook.ts` and
  `building-a-world.mdx:299-315`; model on `UP/packages/world-postgres/src/start-hook.ts`.
  One immutable decision per candidate run id, decided in the run-creating script.
- `hookResumeDedup`: `hook_received` with `params.resumeId` (sha256 digest of the
  payload; same id + same contents → return the committed event; different
  contents → 422). `events.list` returns `resumeId`. Follow the Local World for
  the force-claim redirect on this path (`events-storage.ts:763-768`).
- `hookForceClaim`: `hook_created` with `eventData.force`; the four obligations
  in `interfaces.ts:933-956`, all in one script: `hook_disposed{forceClaimedBy}`
  on the victim's log, token re-pointed, claimer's `hook_created{forceClaimedFrom}`.
  Refuse a running victim below spec 8 with `hook_conflict{forceRefusedReason: 'victim-spec-version'}`.
- `dynamicWorkflowCode`: persist from `run_created` and resilient `run_started`,
  echo on the created run, return from `runs.get` with `resolveData: 'all'`.

**Evidence**: `test/atomic-start-hook.test.ts` calls
`atomicStartHookConformance` (`@workflow/world/test-support/atomic-start-hook-conformance.js`),
modelled on `UP/packages/world-postgres/test/atomic-start-hook.test.ts:70-100` —
all pass. For the suite's clock options follow the Local World
(`UP/packages/world-local/src/storage/atomic-start-hook.test.ts:60-80`), which
D10 makes possible: `advanceClock` fakes `Date` only
(`vi.useFakeTimers({ toFake: ['Date'], shouldAdvanceTime: true })` then
`vi.setSystemTime`), with `retentionReadsAdvanceClock: true`. Own tests for
resume dedupe (including the 422) and force claim
(victim running, victim finished with a retained token, delivery to the victim
afterwards gets `HookForceClaimedError`). `createTestSuite` still passes at spec 8 and spec 9.

### Step 7: Rate limits (spec 10)

Implement rules 25–33 and replace Step 3's blanket 400. Read
`UP/packages/world/src/rate-limits.ts` in full and
`UP/packages/world-postgres/src/storage.ts:494-747, 3999-4110` first.

**Node side, `src/storage/rate.ts`.** One function turns a rate request into
script arguments. It throws only for a `rate_failed` request. For the other
two types rule 25 puts the fence and the run-state checks ahead of every
request-shape refusal, so it computes a verdict and the script reports it at
the right point.

- `rate_created`: `invalid` = the first failing message of
  `assertRateLimitKeyAllowed(key, allowReservedKey)`, `validateRateLimitCall`
  (with `burst` as sent), and the `expiresAt` date check, or empty. When valid:
  `key`, `limit`, `periodMs`, `burst` (dropped unless greater than 1),
  `requestedExpiresAtMs`, `creatorMessageId`, `intervalUs =
  rateLimitIntervalUs(call)`, `toleranceUs = rateLimitToleranceUs(call)`.
- `rate_acquired`: `invalid` when `createdSlot` is not a positive safe integer;
  otherwise `createdSlot`.
- Always: `nowMs`, `MAX_RATE_WAIT_MS`, `RATE_MAX_LATE_WAKES` and the four
  `RATE_GRACE_*` constants, read from `@workflow/world`.

**Lua side, `src/lua/rate.lua`**, composed with the append-with-fence preamble
from Step 2. The whole decision is reads and arithmetic; the writes come last
(validate, then write):

```
rate_created request:
  checks of rules 25 and 26
  decided = reserve(call from ARGV, lateWakes = 0)

rate_acquired request:
  checks of rules 25 and 29, reading P:{runId}:ev[createdSlot] and the last
    log slot in P:{runId}:corr:<correlationId>
  wake = decide_rate_wake(recorded acquireAt, nowMs, recorded periodMs,
                          recorded lateWakes or 0, recorded expiresAt)
  acquire | acquire_late → decided = rate_acquired (rule 30)
  fail                   → decided = rate_failed   (rule 30)
  reserve_again          → decided = reserve(recorded call, with intervalUs and
                             toleranceUs from the recorded meta.rate,
                             lateWakes = min(lateWakes + 1, RATE_MAX_LATE_WAKES))

reserve(call, lateWakes):                       -- rule 27; reads only
  expiresAtMs = min(call.expiresAtMs, nowMs + MAX_RATE_WAIT_MS)
  d = decide_rate_limit(tat = GET P:rate:<key>, intervalUs, toleranceUs,
                        nowUs = nowMs * 1000, deadlineUs = expiresAtMs * 1000)
  return the event type, its eventData (rule 28) and d.tatUs when reserved

writes, in one place, after every check:
  when reserved: SET P:rate:<key> to '%.0f' of tatUs, PEXPIREAT tat + 24 h
  append the decided event through the shared append (slot, seq, seqInBand,
    corr list, meta JSON with x = eventData; meta.rate on a rate_created)
```

`decide_rate_limit`, `rate_grace_ms`, `rate_late_admit_max_ms` and
`decide_rate_wake` are the line-for-line ports of the `@workflow/world`
functions, in one preamble file the parity test can load on its own.

**Node side, after the script.** Map the new error codes (`too-early` carries
`retryAfter`), and return the committed event through `decodeStoredEvent`.

Then set `capabilities.rateLimits: true`. `specVersion` follows from Step 2's
expression and becomes 10. Do not declare `rateEventsInBatch`.

**Evidence**:

- `test/rate-parity.test.ts`: evaluates each Lua port in Redis against its
  JavaScript original from `@workflow/world`, over a table of boundary inputs
  (idle key, `tat` exactly `τ` ahead of now, deadline equal to the slot, each
  `lateWakes` value, a wake exactly at and 1 ms past each grace edge) and at
  least 1000 seeded random inputs. Results are equal, including `tatUs` and
  `acquireAtUs` to the microsecond.
- `test/rate-limits.test.ts`: every case of
  `UP/packages/world-postgres/test/rate-limits.test.ts:137-640`, ported with
  its assertions and driven the same way (`vi.useFakeTimers({ toFake: ['Date'] })`,
  `vi.setSystemTime`, real timers restored in `afterEach`). Give each test a
  fresh key prefix where upstream gives it a fresh `rateLimitScope`. The cases:
  the three in-place commits; the 30-day cap recorded capped; a key shared
  across runs; `rate_acquired` accepted once, only after `acquireAt`, only for
  its own `rate_created`; burst on an idle key, a burst above the limit, and a
  burst refused past a day; burst kept on reserve-again; reserve-again past the
  grace window; a call late on every wake admitted at its largest grace;
  reserve-again past the ceiling with `lateWakes` kept at its largest; a late
  admission failed past the deadline; the refusals (spec 9 run, not in-band,
  `rate_failed` request, empty key) reserving nothing; nothing reserved for a
  finished run; a second `rate_created` refused; a late `rate_acquired` on a
  cancelled run refused; the `$` key rule; one key used with different
  settings (three cases); 12 concurrent calls from 12 runs on one key getting
  distinct rate slots at least one interval apart; `capabilities.rateLimits ===
  true`, `rateEventsInBatch === undefined`, `specVersion === 10` with
  `WORKFLOW_SPEC_VERSION` unset.
- Added to the refusal cases: after each refusal `GET P:rate:<key>` and the
  run's log length and `{ seq, seqInBand }` are unchanged (rule 32); the event
  `create` returned equals the one `events.list` returns, with `Date` fields
  (rules 5 and 28).
- `test/spec10.test.ts`: `WORKFLOW_SPEC_VERSION` unset; asserts a completed run
  has `specVersion === 10`, then `createTestSuite('./dist/index.js')` — all
  pass. Model on `UP/packages/world-postgres/test/spec10.test.ts`.
- `test/spec8.test.ts` and `test/spec9.test.ts` still pass.

### Step 8: Upstream e2e harness, CI, documentation

Write `scripts/e2e-upstream.mjs` (`pnpm e2e`). It must:

1. Ensure `.e2e/upstream` is at the pinned SHA, installed and built.
2. `pnpm build && pnpm pack` this package, `npm install --prefix <tmp> <tarball>`,
   and set `WORKFLOW_TARGET_WORLD=<tmp>/node_modules/better-world-redis`
   (absolute path: the pattern `tests.yml:1626-1649` uses for an out-of-tree
   World; it avoids upstream's 48 h `minimumReleaseAge` and bare-name resolution
   from the runner's cwd).
3. Start a clean Redis and export `WORKFLOW_REDIS_URL`, `WORKFLOW_PUBLIC_MANIFEST=1`
   to the build, the app server and the test runner alike.
4. Run a lane, mirroring `tests.yml:1366-1519` step for step, and always stop
   the app server and Redis on exit.

Lanes (`--lane`):

| Lane | App server | Runner |
|---|---|---|
| `prod` (default; runs are spec 10) | `local-build.test.ts`, then `WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS=1 pnpm start` | `pnpm run test:e2e` with `WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS=1`, `WORKFLOW_E2E_EXPECT_START_HOOK=1` |
| `spec9` | same, plus `WORKFLOW_SPEC_VERSION=9` | same, plus `WORKFLOW_SPEC_VERSION=9` |
| `spec8` | same, plus `WORKFLOW_SPEC_VERSION=8` | same, plus `WORKFLOW_SPEC_VERSION=8` |
| `dev` | `pnpm dev` | `dev.test.ts`, then `pnpm run test:e2e` |

`WORKFLOW_SPEC_VERSION` must reach the build, the app server and the runner
alike: the runner's World stamps the runs it starts, and the tests gate on the
runner's `world.specVersion`.

Common runner env: `DEPLOYMENT_URL=http://localhost:3000` (4173 for sveltekit,
4321 for astro), `APP_NAME`, `WORKFLOW_VM=node|quickjs`,
`NODE_OPTIONS=--enable-source-maps`.

Queue auth stays on. If, and only if, specific tests fail because they reach
the flow route without the key — the reason upstream's own Local lanes set
`WORKFLOW_QUEUE_AUTH=off` (`tests.yml:1034-1040, 1164`) — split the `prod` lane
the way upstream does: one run with `WORKFLOW_QUEUE_AUTH=off` and dynamic
workflows disabled, plus `e2e-dynamic-workflow.test.ts` alone with auth on.
Record which tests forced the split in `README.md`.

Then add:

- `.github/workflows/ci.yml`: Redis service, `pnpm lint`, `typecheck`, `build`, `test`.
- `.github/workflows/e2e.yml`: the lanes above over the upstream app matrix
  (`UP/scripts/create-test-matrix.mjs`) × `node`/`quickjs`.
- `README.md`: install, configuration table, capabilities, operational
  requirements (single primary; AOF persistence, since data in a Redis without
  persistence does not survive a restart; asynchronous replication can lose
  acknowledged writes on failover; protect or keep private the flow route;
  synchronised host clocks, D10; a rate key is shared by everything under one
  key prefix),
  how to run the tests and e2e, and a draft `worlds-manifest.json` entry.

**Evidence**: see Done criteria.

## Test plan

- `test/in-band-fence.test.ts`, `test/atomic-start-hook.test.ts`: upstream conformance suites.
- `test/spec8.test.ts`, `test/spec9.test.ts`, `test/spec10.test.ts`: upstream
  `createTestSuite` at each spec version this World can mint.
- `test/events-*.test.ts`, `test/hooks-*.test.ts`, `test/runs.test.ts`,
  `test/streamer.test.ts`, `test/queue-*.test.ts`: the cases named in Steps 2–6.
- `test/rate-limits.test.ts`, `test/rate-parity.test.ts`: Step 7. The first is
  the only place the fake clock is used besides the start-hook conformance
  file; fake `Date` only, never timers, so the Redis client keeps working.
- `test/package.test.ts`: against the packed tarball installed in a temp
  directory — `require(<dir>)` and `import(<dir>/dist/index.js)` both expose a
  `createWorld` function; with `WORKFLOW_SPEC_VERSION` unset the World reports
  `specVersion` 10, exactly the D8 capabilities (and no `rateEventsInBatch`),
  and `queueAuthMode: 'loopback'`.
- Every refusal test asserts the error class **and** the absence of side
  effects (log length, counters, entity, token owner).
- Verification: `pnpm test` → all pass. `NOT RUN` is not `PASS`: report any
  suite that could not run and why.

## Done criteria

- [ ] `pnpm lint`, `pnpm typecheck`, `pnpm build`, `pnpm test` exit 0.
- [ ] `inBandFenceConformance` and `atomicStartHookConformance` pass with no skipped test.
- [ ] `createTestSuite` passes at spec 8, 9 and 10; the spec 9 and spec 10
      files assert `run.specVersion` is 9 and 10.
- [ ] `test/rate-limits.test.ts` covers all 25 upstream cases and
      `test/rate-parity.test.ts` passes, both with no skipped test.
- [ ] `pnpm e2e -- --app nextjs-turbopack --vm node` and `--vm quickjs` (lane
      `prod`): 0 failed. The start-hook, force-claim, hook-retention,
      dynamic-workflow and the six `experimental_rateLimit` tests ran (not
      skipped), and "stamps the spec version the lane runs at" passed at 10.
      Skipped tests are only Vercel-only describes, app- or VM-gated tests, and
      "experimental_rateLimit: fails a run created below spec 10"; list the
      skipped test names in the report.
- [ ] `pnpm e2e -- --app nextjs-turbopack --vm node --lane spec9`: 0 failed;
      the rate-limit tests skipped and the spec stamp test passed at 9.
- [ ] `pnpm e2e -- --app nextjs-turbopack --vm node --lane spec8`: 0 failed;
      "fails a run created below spec 10" ran and passed.
- [ ] `pnpm e2e -- --app nextjs-turbopack --vm node --lane dev`: 0 failed.
- [ ] `pnpm e2e -- --app hono --vm node` (a non-Next app): 0 failed.
- [ ] `.github/workflows/e2e.yml` covers every app in the upstream matrix. If CI
      has run, every leg is green or its failure is shown to reproduce with
      `@workflow/world-postgres` on the same app (an app problem, not this World's).
- [ ] `grep -rn "world-local" src/` returns nothing; no file under `.e2e/upstream` is modified (`git -C .e2e/upstream status --short` is empty apart from build output).
- [ ] `README.md` documents configuration, capabilities and operational requirements.
- [ ] `.factory/plans/README.md` status row updated.

## STOP conditions

Pause dependent work and report when:

- An e2e test that is not capability-gated needs something D9 puts out of
  scope (for example, a `createBatch` or `invoke` path that fails instead of skipping).
- A Lua port cannot be made to agree with its `@workflow/world` original to the
  microsecond (the parity test fails for a reason other than a porting mistake).
  Do not loosen the comparison; report the inputs.
- A rate-limit e2e test fails on timing alone while `test/rate-limits.test.ts`
  passes: report the measured spacing before changing any rule.
- A test can only pass by modifying upstream code, or by declaring a capability
  whose contract is not implemented.
- A contract rule cannot be met atomically in one Lua script on a single-primary
  Redis, so D4 or the one-script rule would have to change.
- `@workflow/world-testing` or the `test-support` suites cannot run from npm
  outside the upstream monorepo after proportionate diagnosis (for example
  vitest `server.deps.inline`); do not vendor a copy without asking.
- The pinned upstream SHA no longer builds, or the owner asks to move the pin:
  re-verify the cited lines first.
- The owner changes D1, D3 or D4: each changes scope (D1 back to spec 9 drops Step 7
  and the `spec10` checks; D3 changes the auth work and which conformance tests
  run; D4 invalidates the keyspace).

Continue independent in-scope work meanwhile. A failing test or a citation that
moved by a few lines is a reason to investigate, not to stop.

## Maintenance notes

- **Upstream moves fast.** The pin is one commit on a repository that changes
  the World contract in minor releases. Re-run `pnpm e2e` before raising any
  `@workflow/*` dependency, and bump the pin and the dependencies together.
- **Reviewers should scrutinise**: every Lua script for a write before a
  possible refusal; the settle scripts for a missing lease-token check; the token
  liveness test being defined once; `createQueueHandler`'s handling of
  `timeoutSeconds: 0` versus non-finite values; anything in Node that reads
  then writes Redis for an operation the contract calls atomic; the rate
  script for a `tat` written before a refusal, a microsecond value passed
  through `tostring` or `cjson`, and a constant restated in Lua.
- **The Lua rate functions are a copy of upstream code.** When
  `@workflow/world` changes `rate-limits.ts`, the parity test fails; port the
  change, do not relax the test.
- **Rate limits lose capacity, never over-admit**: a reservation whose write
  is then lost (a failover, a delivery that dies before reading the reply) is
  a rate slot nobody uses. A Redis restart without AOF forgets every `tat`,
  which briefly lets a key run faster than its limit.
- **Known gaps in upstream's own Worlds** that this plan does not copy: the
  Postgres World returns no `sinceCursor` delta on `hook_conflict`, and its
  `resumeId` path never answers `HookForceClaimedError`. Follow the Local World there.
- **Documentation conflicts upstream** (the code and the spec 9 README win):
  `building-a-world.mdx:749` says to export a default World instance;
  `upgrading-to-v5.mdx:88` says the `{ timeoutSeconds }` contract is gone;
  `building-a-world.mdx:737-745` says CI runs e2e for manifest entries.
- **Deferred, in likely order**: `events.createBatch` with `rateEventsInBatch`
  (saves a round trip per rate call and lets calls made at once be decided in
  one reservation); `events.subscribe` live feed over pub/sub; `deleteDataMany` and `$retention: 0`
  purge; `queueBatch`; deployment pinning (`deploymentAffinity`); `invoke`;
  Redis Cluster; listing in `worlds-manifest.json` and publishing to npm.
- **Operational limits to keep documented**: a Redis without AOF loses runs on
  restart; failover with asynchronous replication can drop the most recent
  acknowledged events, which can leave a run's log shorter than a worker
  believes (the in-band fence then refuses that worker's next write, and it reloads).
