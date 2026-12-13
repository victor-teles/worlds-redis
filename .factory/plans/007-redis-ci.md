# Plan 007 — Make worker contention deterministic and test Redis 7.0 and 8.x on every PR

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- .github/workflows/ci.yml test/queue-gate.test.ts test/queue-helpers.ts test/global-setup.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — S
- **Risk** — MED
- **Depends on** — [006](006-worker-drain.md)
- **Category** — tests
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

[Main CI](https://github.com/victor-teles/worlds-redis/actions/runs/47972650958/job/147162308949) failed a worker participation assertion after its overlap check passed. Eight isolated reruns passed locally. That does not establish a cause. The test needs a reproducible two-worker setup, and every PR should run the fault regressions on the minimum supported Redis and a current 8.x line.

## Current state

The two-World case in `test/queue-gate.test.ts` adds random delay and relies on both workers being scheduled. The reusable check in `.github/workflows/ci.yml` runs Node 24 with one floating Redis 7 service. `test/global-setup.ts` uses the configured service or starts a disposable container. The local audit saw 342 passes and 21 Local-only skips per Redis version before new tests.

```text
.github/workflows/ci.yml:8  workflow_call:
.github/workflows/ci.yml:26  image: redis:7-alpine
test/queue-gate.test.ts:458  setTimeout(resolve, 5 + Math.random() * 15)
test/queue-gate.test.ts:484  expect(overlaps).toBe(0);
test/queue-gate.test.ts:486  expect(byA.deliveries.length).toBeGreaterThan(0);
test/queue-gate.test.ts:487  expect(byB.deliveries.length).toBeGreaterThan(0);
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/queue-gate.test.ts test/worker-crash.test.ts test/lost-reply.test.ts test/queue-parked.test.ts test/queue-wake.test.ts test/queue-fairness.test.ts test/gate-recovery.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Keep the one-run exclusivity assertion, cross-worker contention, all 60 distinct non-coalescible sends and proof both workers consumed. Repeating a failed CI job cannot substitute for a synchronization barrier.
- Keep the read-only workflow permissions, pinned action revisions, frozen lockfile, `workflow_call` and existing push and pull request triggers. Do not introduce secrets or weaken the release dependency.
- Follow the `held` and `until` test helpers. Use bounded event barriers, unique prefixes and reliable cleanup.

## Scope

- **May modify** — `.github/workflows/ci.yml`, `test/queue-gate.test.ts`, `test/queue-helpers.ts`, `test/global-setup.ts`, `README.md`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Release publishing logic, worker production changes, the upstream E2E matrix, or claiming a hosted result from local runs.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Force participation before contention

Use one slot per worker. Start A first and wait until it holds the first message for run X. Start B and hold the first message for run Y. Include both in the original 60. Queue a second X with a distinct wait name while both are occupied. Release B only. Confirm via Redis that B has moved this message behind X's gate while A still owns it. Then enqueue the remaining 57 across the three runs with unique wait names, release A and await all completions. Track unique IDs, per-run active counts and per-worker participation through teardown. Remove random sleeps as the source of overlap.

### 2. Exercise both Redis generations

Run the reusable check as a matrix over a fixed available 7.0 patch and a supported, explicitly pinned 8.x patch. Start with the demonstrated 7.0.15 and 8.2.3 for reproduction and record the actual server versions. Fail if the service differs from its configured line. Preserve build before tests so the child process imports fresh output. Keep both legs visible on failure and preserve the check name used by branch protection or provide a stable aggregate.

### 3. Check fault coverage

Ensure Vitest discovers lost replies, refusal parking, subscription recovery, the 10,000-message backlog, gate recovery and real process death on both legs. Reproduce the matrix locally using isolated services. Document the per-version commands and separate later hosted evidence from local validation.

## Test plan

- Repeat the coordinated test at least 20 times per version with `pnpm exec vitest run test/queue-gate.test.ts -t "never runs two orchestrator"`. Fail on the first missed barrier, duplicate, overlap, unfinished message or skipped worker.
- Run the full suite on both services. Inspect the discovered test names and skips. Check the matrix on push, PR and reusable invocation by reviewing the workflow diff and running `actionlint .github/workflows/ci.yml` when available.

## Done criteria

- [ ] Both Redis lines run every targeted regression, the 60 completions are unique, both workers participate and measured overlap is zero.
- [ ] Record repeated and full-suite results by version, including skips. Verify either matrix failure blocks a successful reusable check. List hosted evidence as pending until observed.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 007 in the index.

## STOP conditions

Pause a change to a required external check name if the existing gate cannot be preserved in the workflow. Report a reproducible production defect separately instead of weakening assertions. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Revisit patch pins periodically and retain 7.0 coverage until the supported minimum changes. Pull requests should remain free of long-running disaster drills.
