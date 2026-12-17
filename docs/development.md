# Development

```bash
pnpm install
pnpm lint
pnpm typecheck
pnpm build
pnpm test        # unit + upstream conformance suites
```

`pnpm test` uses `WORKFLOW_REDIS_URL` when set, otherwise it starts a
disposable `redis:7-alpine` container with Testcontainers (Docker required).
Each test file uses a key prefix of its own. It runs upstream's
`inBandFenceConformance`, `atomicStartHookConformance` and the
`@workflow/world-testing` suite at spec 8, 9 and 10.

Set `WORKFLOW_REDIS_EXPECT_VERSION` to make the run fail unless the server's
`redis_version` is that version or starts with it (`7.0` matches `7.0.15`).
CI (`.github/workflows/ci.yml`) runs lint, typecheck, build and the full suite
once per Redis line in a matrix: `redis:7.0.15-alpine`, the oldest supported
line, and `redis:8.2.3-alpine`. The patches are pinned, so bump them on
purpose. Each leg then requires the fault suite from the run's JSON report
(`scripts/release-gate.mjs suite`): `test/lost-reply.test.ts`,
`test/worker-crash.test.ts` and `test/deployment-recovery.test.ts` must each
have run with at least one passing test, no failure and no skip. A second
matrix runs the [soak](redis-recovery.md#soak) smoke profile on each line,
on a `redis-server` binary copied from the pinned `redis:<version>` image. The
`Lint, typecheck, build, test` check passes only when every Redis and soak leg
passes, and fails when a leg fails, is cancelled or is skipped. The release
workflow calls the same workflow before it publishes. To run both legs
locally, use one disposable server per version:

```bash
docker run -d --rm --name redis-7015 -p 127.0.0.1:56370:6379 redis:7.0.15-alpine
docker run -d --rm --name redis-823 -p 127.0.0.1:56382:6379 redis:8.2.3-alpine
pnpm build
WORKFLOW_REDIS_URL=redis://127.0.0.1:56370 WORKFLOW_REDIS_EXPECT_VERSION=7.0.15 pnpm test
WORKFLOW_REDIS_URL=redis://127.0.0.1:56382 WORKFLOW_REDIS_EXPECT_VERSION=8.2.3 pnpm test
docker stop redis-7015 redis-823
```

A local pass on both servers is local evidence only. It does not show the
hosted CI result, which comes from the GitHub Actions run of the commit.

## End-to-end suite

`pnpm e2e` runs the Workflow SDK's own end-to-end suite
(`packages/core/e2e` in [vercel/workflow](https://github.com/vercel/workflow),
at the commit pinned in `scripts/e2e-upstream.mjs`) against this World, the way
upstream runs it against its Postgres World:

```bash
pnpm e2e -- --app nextjs-turbopack --vm node                # prod lane, spec 10
pnpm e2e -- --app nextjs-turbopack --vm quickjs
pnpm e2e -- --app nextjs-turbopack --vm node --lane spec9   # spec 9 runs
pnpm e2e -- --app nextjs-turbopack --vm node --lane spec8   # spec 8 runs
pnpm e2e -- --app nextjs-turbopack --vm node --lane dev     # `pnpm dev` server
pnpm e2e -- --app hono --vm node
pnpm e2e -- --app nextjs-turbopack -t 'sleeping'            # some tests only
pnpm e2e -- --help
```

What it does:

1. Clones upstream into `.e2e/upstream` at the pinned commit, installs it with
   its own pnpm and builds its packages, once per commit (stamp:
   `.e2e/upstream-stamp.json`). Upstream needs Node.js >= its
   `.node-version`; when the current Node.js is older, the script downloads
   that version into `.e2e/node/` (checksum verified) and uses it for the run.
   The first run takes a while (the SWC plugin is built from Rust, so `cargo`
   must be installed).
2. Builds and packs this package, installs the tarball into a temporary
   directory outside the repository, and points `WORKFLOW_TARGET_WORLD` at it
   by absolute path.
3. Starts a disposable `redis:7-alpine` container on a free port (or a local
   `redis-server` when Docker is missing). With `--redis-url` (or
   `WORKFLOW_REDIS_URL`) it reuses that Redis under a key prefix of its own,
   flushed before and after.
4. Builds the workbench app with upstream's `local-build.test.ts`, starts it
   (`pnpm start`, or `pnpm dev` in the dev lane) with dynamic workflows on,
   waits for its manifest, and runs `pnpm run test:e2e` with
   `WORKFLOW_E2E_EXPECT_START_HOOK=1` and
   `WORKFLOW_E2E_EXPECT_DYNAMIC_WORKFLOWS=1`. `WORKFLOW_PUBLIC_MANIFEST=1`,
   the Redis URL and the lane's `WORKFLOW_SPEC_VERSION` reach the build, the
   app and the runner alike. Queue auth stays on.
5. Always stops the app server and Redis, also on Ctrl-C.

Logs and vitest JSON reports go to `.e2e/logs/<run>/` (`setup.log`,
`app-build.log`, `app-server.log`, `runner.log`, `summary.txt`). The script
exits non-zero when any test fails, and when no test passed: an empty lane
proves nothing.

For release evidence, `--evidence <file>` writes what was tested as JSON:
the commit and whether the tree was clean, the package name and version as
packed and as installed from the tarball, the tarball's sha256, the
upstream commit, the app, VM and lane, Node.js, and the passed, failed and
skipped counts. `--expect-commit <sha>` fails unless `HEAD` is that commit
with a clean tree, and `--package-version <v>` packs the package as that
version (package.json is restored right after packing). The evidence file is written on failure too, with
`result: "failed"`.

| Lane             | App server                      | Runner                          |
| ---------------- | ------------------------------- | ------------------------------- |
| `prod` (default) | built app, `pnpm start`         | `test:e2e` (runs are spec 10)   |
| `spec9`          | same, `WORKFLOW_SPEC_VERSION=9` | same, `WORKFLOW_SPEC_VERSION=9` |
| `spec8`          | same, `WORKFLOW_SPEC_VERSION=8` | same, `WORKFLOW_SPEC_VERSION=8` |
| `dev`            | `pnpm dev`                      | `dev.test.ts`, then `test:e2e`  |

CI (`.github/workflows/e2e.yml`) runs the `prod` lane over upstream's app
matrix x `node`/`quickjs` on every pull request, plus the other lanes on
nextjs-turbopack, and every lane over every app nightly.

### Queue auth in e2e

Upstream runs its Local World e2e lanes with `WORKFLOW_QUEUE_AUTH=off`,
because the test runner there cannot always present the app's key. This
World keeps the key in Redis, so the runner, the CLI and the app all share it
and the suite runs with queue auth on. `--queue-auth-split` reproduces
upstream's split (the suite with auth off and dynamic workflows off, then
`e2e-dynamic-workflow.test.ts` alone with auth on) should a test ever need it;
no test needs it at the pinned commit.

## Releases

`.github/workflows/release.yml` runs on a version tag (`v1.2.3`). The version
comes from the tag: CI stamps it into `package.json` when packing and
publishing, so release by pushing a tag, with no version bump commit of
your own; after a successful publish, `bump` commits it to the default branch:

```bash
git tag v1.2.3 && git push origin v1.2.3
```

Every job checks out the tagged commit:

| Job       | Needs                    | Permissions                  | What it does                                                                                                                                                                                                                                                                |
| --------- | ------------------------ | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `check`   | —                        | `contents: read`             | The CI workflow: both Redis lines with the fault suite, and the soak smoke on both                                                                                                                                                                                          |
| `smoke`   | —                        | `contents: read`, no token   | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` with `--expect-commit`, `--package-version` and `--evidence`. Clones and builds the pinned upstream from scratch, with no cache                                                                                  |
| `gate`    | `check`, `smoke`         | `contents: read`, no token   | Runs even after a failure. Publishes only when `check` and `smoke` both succeeded and the evidence names the tagged commit, a clean tree, the tag's version (packed and installed), a tarball digest and a nonempty run with no failure (`scripts/release-gate.mjs decide`) |
| `publish` | `check`, `smoke`, `gate` | `contents: read`, `id-token` | Stamps the tag's version into `package.json`, rebuilds from a fresh checkout and publishes with npm provenance                                                                                                                                                              |
| `bump`    | `publish`                | `contents: write`, no secret | Commits the tag's version to `package.json` on the default branch (`chore(release): v1.2.3`), unless it is already there                                                                                                                                                    |

A failed, cancelled, skipped or missing gate blocks publishing. No
validation job holds a write permission or a secret, and the jobs that run
upstream code keep no checkout token. `publish` consumes nothing the other
jobs produced: it rebuilds. The digest in the gate's summary is evidence of
the tarball the smoke job built and tested from the same commit, not a
claim that the published bytes are identical.

Test the gate decisions locally, without publishing:

```bash
pnpm exec vitest run test/release-gates.test.ts
NEEDS='{"check":{"result":"success"},"smoke":{"result":"skipped"}}' \
  node scripts/release-gate.mjs decide --require check,smoke \
  --evidence evidence.json --commit "$(git rev-parse HEAD)" --tag v0.1.0
```

Branch protection, and who may push a version tag, are repository settings
outside these files. Before raising production traffic on a release, also
follow the [rehearsal](redis-recovery.md#before-raising-traffic) on the
candidate.

## Draft `worlds-manifest.json` entry

For upstream's [`worlds-manifest.json`](https://github.com/vercel/workflow/blob/main/worlds-manifest.json)
(not submitted):

```json
{
  "id": "better-world-redis",
  "type": "community",
  "package": "better-world-redis",
  "name": "Redis (spec 10)",
  "description": "Redis World with the in-band fence and rate limits (spec 10), Lua-scripted atomic event log, durable leased queue with per-run gating, and Redis-backed streams.",
  "repository": "https://github.com/victor-teles/worlds-redis",
  "docs": "https://github.com/victor-teles/worlds-redis#readme",
  "features": [],
  "env": {
    "WORKFLOW_TARGET_WORLD": "better-world-redis",
    "WORKFLOW_REDIS_URL": "redis://localhost:6379"
  },
  "services": [
    {
      "name": "redis",
      "image": "redis:7-alpine",
      "ports": ["6379:6379"],
      "healthCheck": {
        "cmd": "redis-cli ping",
        "interval": "10s",
        "timeout": "5s",
        "retries": 5
      }
    }
  ]
}
```
