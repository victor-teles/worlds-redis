# Plan 013 — Add opt-in SDK run encryption with safe key rotation

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/index.ts src/config.ts src/encryption.ts test/encryption.test.ts test/fixtures/encrypted-workflow.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [012](012-payload-retention.md)
- **Category** — security
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

The Redis World does not supply an SDK encryption key. Workflow payloads can therefore remain readable in Redis and backups. The SDK can encrypt supported fields when it receives a stable per-run key both before creation and during later replay. A rotation that changes that key for an existing run can make durable work unreadable.

## Current state

`createWorld` combines storage, queue and streaming in `src/index.ts`. `src/config.ts` resolves options before environment settings. `node_modules/@workflow/world/dist/interfaces.d.ts` defines two `getEncryptionKeyForRun` overloads. The [Postgres encryption guide](https://workflow-sdk.dev/worlds/postgres-encryption) provides a rotation model. Verify the actual installed SDK paths independently.

```text
src/index.ts:27  export function createWorld(options: RedisWorldOptions = {}): RedisWorld {
src/index.ts:54  return {
src/config.ts:23  export type RedisWorldOptions = Partial<RedisWorldConfig>;
README.md:89  zero-retention purge, analytics, run encryption keys, deployment affinity.
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/encryption.test.ts test/retention.test.ts test/streamer.test.ts test/hook-resume-dedup.test.ts test/smoke.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Expose the optional method only when configured. Resolve `getEncryptionKeyForRun(run)` and `getEncryptionKeyForRun(runId, context?)` to the same 32-byte key for a protected run, including a call before the run exists. Leave payload encryption and authentication to the SDK.
- Use a server-only secret source and a documented standard derivation using Node crypto or a compatible SDK helper. Store no master or derived keys in Redis, source, fixtures, persisted options, errors or logs. Generate ephemeral secrets in tests.
- Preserve legacy unencrypted runs through an explicit pre-activation policy. Missing required keys, malformed IDs, ambiguous selection and invalid configuration fail closed. Retention protections continue independently.

## Scope

- **May modify** — `src/index.ts`, `src/config.ts`, `README.md`.
- **Create** — `src/encryption.ts`, `test/encryption.test.ts`, `test/fixtures/encrypted-workflow.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — A bespoke encryption format, retroactive rewriting, third-party key management provisioning, production secrets, or promises that all Redis metadata is encrypted.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Define an immutable key selection policy

Configure an independent activation boundary and complete ordered schedule of version IDs and effective timestamps. Validate the schedule against an authoritative version manifest or pinned digest independent of the supplied secrets. Load the secret ring separately and refuse missing versions. Only IDs provably before activation qualify for plaintext. Use the creation time encoded by the SDK run ID for selection so pre-create and later lookups agree. Verify supported ID formats with the installed SDK. Bind derivation to an immutable domain and full run ID, use a documented HKDF-SHA-256 construction and test against an independent vector. Avoid mutable process deployment or current wall time in key selection.

### 2. Wire both overloads and real SDK calls

Implement the key provider in `src/encryption.ts`, validate configuration once and expose the typed hook through `createWorld`. Keep secret material out of serialized configuration and diagnostics. Verify how the runtime uses it for start, worker, hook and forwarded stream paths. Document fields actually protected, plus remaining plaintext surfaces such as routing metadata, attributes and any unprotected snapshot, stream or queue fields.

### 3. Plan activation, rotation and rollback

Distribute the complete ring to every reader and writer before a future activation time. Reject incompatible writers operationally before cutover. Keep historical versions until runs, retained data and relevant backups expire. Roll back to a key-aware build retaining required versions. Explain clock skew, recovery, secret location and loss consequences without example credentials.

## Test plan

- In `test/encryption.test.ts` compare known derivations, both overloads, separate runs, exact cutoff boundaries, disabled mode, duplicate versions, malformed material, missing historical keys, removal of an entire first or intermediate schedule entry, and wrong keys. Verify failures do not fall back to plaintext or leak secrets.
- Run `test/fixtures/encrypted-workflow.ts` through the real Workflow SDK using the `@workflow/world-testing` server pattern from `bench/workflows.bench-test.ts` or its supported runtime APIs. Use two World processes, pre-activation and rotated runs, a hook, step, stream and restart. Check decrypted results and inspect Redis for unique plaintext sentinels on each claimed protected surface.
- Include a mismatched worker and rollback to a compatible ring. Exercise zero retention on encrypted runs and verify old keys remain necessary only for retained data.

## Done criteria

- [ ] Both SDK signatures yield the same expected key before and after start and rotation. Existing unencrypted workflows still replay.
- [ ] A real workflow round trip proves each documented encryption claim. Missing material fails explicitly and diagnostics expose no key material.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 013 in the index.

## STOP conditions

Pause activation if the installed runtime silently ignores encryption failures, supported IDs lack a stable pre-create discriminator, or required keys cannot be selected consistently across workers. Keep encryption off by default. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Include key availability in restore drills. Review SDK serialization paths after upgrades. Encryption does not confer authorization or eliminate retention duties.
