# Plan 017 — Commit fenced event batches and qualify batched rate decisions

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/index.ts src/storage/events.ts src/storage/event-request.ts src/storage/rate.ts src/storage/retention.ts src/lua/events.ts src/lua/rate.ts src/lua/retention.ts src/lua/event-batch.ts src/errors.ts test/event-batch.test.ts test/rate-batch.test.ts bench/workflows.bench-test.ts README.md test/rate-limits.test.ts .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P2
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [015](015-release-evidence.md)
- **Category** — perf
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

The SDK can combine event writes and rate decisions on a single run. Advertising batching changes runtime behavior immediately and a stale batch can corrupt replay or consume rate capacity. Preserve single-write behavior and qualify rate items separately before claiming a performance gain.

## Current state

`src/storage/events.ts` builds requests and decodes events through `decodeStoredEvent`. `src/lua/events.ts` checks the fence, dispatches one event and advances counters. `src/lua/rate.ts` performs integer rate decisions. `test/rate-limits.test.ts` currently requires the batch flag to be absent. Read the exact result types in `node_modules/@workflow/world/dist/events.d.ts` and contract in `interfaces.d.ts` for the installed SDK.

```text
src/storage/events.ts:243  async function create(
src/lua/events.ts:118  local function append(eventType, correlationId, data, x, metaJson)
src/lua/events.ts:766  local outcome, refusal = handler(run)
src/index.ts:43  const capabilities: WorldCapabilities = {
src/index.ts:45  rateLimits: true,
test/rate-limits.test.ts:698  expect(fresh.capabilities?.rateEventsInBatch).toBeUndefined();
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/event-batch.test.ts test/rate-batch.test.ts test/events-log.test.ts test/in-band-fence.test.ts test/rate-limits.test.ts test/rate-parity.test.ts test/events-lifecycle.test.ts test/retention.test.ts test/lost-reply.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Benchmark | `BENCH_RUNS=200 BENCH_WORLDS=redis pnpm bench` | Comparable single and batched workloads |
| Packed SDK | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | Real runtime uses batch and single paths |

## Implementation rules relevant to this plan

- `events.createBatch(runId, events, params)` is itself a capability. Preserve spec selection, legacy singles, binary blobs, `occurredAt`, attribution, data resolution, retention and per-entity ordering. Do not expose a partial implementation.
- An attempt losing the fence writes nothing. An evaluated batch may accept some items and refuse others. Return one outcome per input. Refuse later dependent items after an earlier refusal for the same correlation. Do not retry a whole ambiguous batch containing starts, retries or other non-convergent effects.
- Keep the app clock for GCRA, exact integer representation and the single-event late-wake and deadline rules. Keep `rateEventsInBatch` absent until independently proved. Use [the pinned SDK design](https://github.com/vercel/workflow/blob/5382eb33794c83aafd5fb1131aa88558b7167cf1/packages/core/src/runtime/spec8/batched-event-writes.md) alongside actual caller tests.

## Scope

- **May modify** — `src/index.ts`, `src/storage/events.ts`, `src/storage/event-request.ts`, `src/storage/rate.ts`, `src/storage/retention.ts`, `src/lua/events.ts`, `src/lua/rate.ts`, `src/lua/retention.ts`, `src/errors.ts`, `bench/workflows.bench-test.ts`, `README.md`, `test/rate-limits.test.ts`.
- **Create** — `src/lua/event-batch.ts`, `test/event-batch.test.ts`, `test/rate-batch.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Queue batching, changing allowed specs, loosening the in-band fence, changing time sources or introducing a different rate policy.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Define request and item validation

Model the SDK's actual batches in fixtures before implementation. Apply explicit count and byte limits. Reject malformed or unsupported requests as a whole, including `run_created`, `run_started`, `run_cancelled`, `hook_created`, `hook_disposed`, `attr_set` and unsupported duplicate entity combinations. Support the legal created-then-started step pair with input only on creation. Check speculative same-entity sequences against the pinned callers. Keep hook receipt on the single path where required.

### 2. Allocate one ordered block

Share transition logic with singles. Validate all request-level constraints and the single `expectedSeqInBand` comparison before mutation. Preserve the single-event precedence of a stale-fence error over state-dependent refusals. Stage decisions and refuse invalid state before applying writes. Redis script errors do not roll back. Commit survivors in input order with dense slots, matching entity and correlation indexes and durable recovery signals. Advance `seq` and `seqInBand` by actual allocations. If live subscriptions are installed, use the same event notification hook as singles and run `pnpm exec vitest run test/event-feed.test.ts` in addition to the focused checks. Return SDK item statuses, errors, entities, `allocated` and any required `eventCount` skipped-slot report and `hasMore` through the existing decoders.

### 3. Qualify batched rates separately

Allow in-band `rate_created` and `rate_acquired` only in the supported tail. Evaluate them in order after the fence, including multiple uses of one rate key. Return the committed acquired, scheduled or failed event or matching refusal code. A deferred 503 item must commit no event or reservation of its own. Retain earlier successful siblings and their reservations and report them in order. Retry only the deferred item. Update the absence assertion and set `rateEventsInBatch` only after rate parity, retry and concurrency tests pass. If ordinary event batching qualifies but rates do not, retain the method without the rate flag and keep rate writes single. If ordinary batching fails qualification, withhold both. A rate-only gain cannot override a failed base path.

## Test plan

- In `test/event-batch.test.ts` compare equivalent singles and batches including bytes, timestamps, attribution, mixed refusals, same-entity ordering, paired starts, terminal events, late completions, unsupported requests and size boundaries. Race two writers against one fence and verify zero losing mutations including indexes, cleanup and notifications. Inject a lost reply using `test/redis-faults.ts`.
- In `test/rate-batch.test.ts` reuse the fake clock and independent expectations from `test/rate-parity.test.ts`. Test same-key contention, late wakes, mixed rate tails, 400/409/425, deferred failure, stale fence and exact reservations. Ensure no new reservation for an unaccepted attempt.
- Run single-only, event-batch and rate-batch modes against matched workflow loads. Record round trips, throughput, script tail duration and claim lag on Redis 7.0 and 8.x. Verify packed SDK invocation in enabled and fallback cases.

## Done criteria

- [ ] Each accepted item has a dense durable slot. Every refusal and skipped-slot report agrees with the installed runtime. Losing attempts leave all state unchanged.
- [ ] Only measured and verified paths are exposed. Both modes retain conformance, and reported gains exceed run-to-run variation without material claim or lease regressions.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 017 in the index.

## STOP conditions

Withhold the affected capability if the installed runtime and type commentary disagree on a required sequence, a refused batch can mutate state, or the benchmark cannot justify the extra path. Document the exact case and keep working single writes. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Scrutinize shared validation and partial failure on each new event type. An earlier reservation may be lost on promotion. Batch correctness on an intact primary does not alter that operational limit.
