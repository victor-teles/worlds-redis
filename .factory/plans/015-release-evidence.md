# Plan 015 — Require release checks and schedule Redis recovery drills

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- .github/workflows/ci.yml .github/workflows/e2e.yml .github/workflows/release.yml .github/workflows/reliability.yml scripts/e2e-upstream.mjs scripts/redis-recovery.mjs scripts/redis-soak.mjs test/release-gates.test.ts README.md docs/redis-recovery.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — L
- **Risk** — MED
- **Depends on** — [007](007-redis-ci.md), [008](008-deployment-recovery.md), [009](009-redis-disaster-recovery.md), [012](012-payload-retention.md), [013](013-run-encryption.md), [014](014-operational-signals.md)
- **Category** — tests
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

The [upstream run](https://github.com/victor-teles/worlds-redis/actions/runs/47972651051) passed 27 test jobs while a separate [base CI check](https://github.com/victor-teles/worlds-redis/actions/runs/47972650958/job/147162308949) failed. Publishing currently waits on reusable base CI alone. Require the fault suite and a packed-package SDK run on the same revision. Exercise slower failure modes on a separate schedule and before increasing production traffic.

## Current state

`.github/workflows/e2e.yml` already runs upstream app, VM and spec lanes. `scripts/e2e-upstream.mjs` builds and installs a tarball outside the checkout at a pinned Workflow revision. `.github/workflows/release.yml` grants publish permissions only to its publish job. The prior plans add a two-version CI matrix, a real worker crash fixture, a standalone Redis recovery drill and diagnostics.

```text
.github/workflows/release.yml:34  uses: ./.github/workflows/ci.yml
.github/workflows/release.yml:38  needs: check
.github/workflows/ci.yml:26  image: redis:7-alpine
scripts/e2e-upstream.mjs:5  *   pnpm e2e -- --app nextjs-turbopack --vm node --lane prod
scripts/e2e-upstream.mjs:36  const UPSTREAM_SHA = '5382eb33794c83aafd5fb1131aa88558b7167cf1';
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/release-gates.test.ts test/lost-reply.test.ts test/worker-crash.test.ts test/deployment-recovery.test.ts test/queue-parked.test.ts test/maintenance.test.ts test/encryption.test.ts test/retention.test.ts test/diagnostics.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Packed SDK run | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | Real workflow tests use the installed tarball |
| Recovery drill | `node scripts/redis-recovery.mjs --scenario all` | Intact history and induced loss verified |
| New short soak | `node scripts/redis-soak.mjs --profile smoke` | Ledger closes and fixture processes exit |

## Implementation rules relevant to this plan

- Keep pinned actions, read-only validation jobs, tag/version and prerelease checks, existing npm provenance and publish permissions. Tests must work without publishing credentials. No pushes, release tags, live failure injection or publishing as validation.
- Use network access for the pinned upstream checkout, package installs and its build tools, including Rust/Cargo where needed. Use disposable Redis only. The E2E harness clears its dedicated prefix. Keep full existing PR and nightly SDK coverage.
- Build soak and recovery fixtures against the package under test. Never attach destructive pressure tests to an inherited Redis service. Keep sanitized reports with commit, package digest, upstream SHA, environment, workload, seed, timeouts and actual test counts.

## Scope

- **May modify** — `.github/workflows/ci.yml`, `.github/workflows/e2e.yml`, `.github/workflows/release.yml`, `scripts/e2e-upstream.mjs`, `scripts/redis-recovery.mjs`, `README.md`, `docs/redis-recovery.md`.
- **Create** — `.github/workflows/reliability.yml`, `scripts/redis-soak.mjs`, `test/release-gates.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Publishing, configuring external branch protection, product traffic shifts, managed-provider drills and pretending a nightly result from another revision covers a release.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Require same-revision checks

Keep reusable CI on both Redis lines and add a blocking packed SDK smoke job using the existing harness. Check out the exact release commit, verify the tested package version and record the tarball digest. The required match is commit plus package version. Keep the existing isolated publish rebuild and label the digest as evidence of the tested tarball only. Do not claim byte-for-byte equivalence. Make publish require successful outcomes for both gates, including cold start without traffic, lost replies, real process death and two-build recovery. Fail on cancelled, skipped or empty required lanes. Keep publish independent of upstream build scripts and their untrusted outputs except for explicitly verified evidence. Require nonempty tests against the expected SHA and package version before the smoke job can succeed.

### 2. Build an accountable soak

Add smoke and long profiles to `scripts/redis-soak.mjs`. Use deterministic seeds, a workload duration and a bounded drain window. Include long-lived binary streams, worker churn, sleeping and hook-waiting runs spanning two builds, reconnects, memory pressure with noeviction, and recovery after pressure subsides. Track logical operations, accepted IDs, ambiguous requests, dedupe mappings, legitimate retries, gate coverage and stream digests outside Redis. Reconcile ambiguous replies using the original operation receipt, independently observed Redis state and the handler ledger. Fail the run if any outcome remains unknown. After drain allow only deliberately scheduled future timers or untriggered hook waits with identified durable coverage. Any overdue or unexplained remainder fails.

### 3. Schedule and interpret evidence

Add a nightly and manually selectable workflow for long soak and Redis restart, restore and promotion scenarios. Include a bounded short smoke in the pre-release checks. Capture throughput, tail latency, oldest eligible age, memory trend, evictions, replication lag, script duration, leases and parked reasons. Set pass criteria for data integrity in code. Document baseline-based capacity budgets, required pre-expansion rehearsal on the candidate, failure triage and a rollback or pause procedure.

## Test plan

- In `test/release-gates.test.ts` cover ledger classification, missing and multiply accounted IDs, a coalesced wake, a legitimate redelivery, corrupted stream order and deliberately absent stale-replica writes. Only an explicitly faulted promotion or point-in-time restore can explain missing history.
- Run both script commands above and `node scripts/redis-soak.mjs --profile long` on isolated resources. Bound execution and fail on leaks, unaccounted work, silent parking, lost chunks, unexpected eviction or stalled recovery. A planned promotion showing a lost reservation must be reported as a demonstrated limit.
- Inspect the Actions dependency graph with `actionlint` when available. Test the gate logic with a local non-publishing fixture for failed CI, failed smoke, SHA mismatch, skipped lane and success. Check evidence from an authorized hosted run separately when available.

## Done criteria

- [ ] Publication depends on successful fault and packed SDK checks at the exact commit. No validation job receives write or publish credentials.
- [ ] Both soak profiles and recovery drills produce auditable pass or fail results. Every accepted logical operation is complete, explicitly covered, outstanding with a valid reason, or parked as expected. Unexplained differences are zero.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 015 in the index.

## STOP conditions

Pause a release-workflow change if it grants credentials to tests, allows a failed required job through, or cannot establish which revision was tested. Report missing hosted evidence explicitly. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Keep ordinary PR feedback separate from longer drills. Preserve an explicit artifact trail for the candidate, verify managed failover separately and rerun capacity tests when workload, Redis settings or client versions change.
