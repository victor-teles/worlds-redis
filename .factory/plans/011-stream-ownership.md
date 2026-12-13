# Plan 011 — Make run-scoped stream access safe without breaking global names

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/streamer.ts src/lua/streams.ts src/index.ts src/config.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/streamer.test.ts test/stream-ownership.test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P1
- **Effort** — M
- **Risk** — HIGH
- **Depends on** — [002](002-reconnect-safety.md)
- **Category** — security
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

Two direct writers used the same raw name under different run IDs. Their bytes mixed, and a third run ID could read them. The SDK normally builds run-specific user names, but a reader accepting arbitrary names cannot rely on its run argument for authorization. Retention also needs reliable ownership before it can delete bytes.

## Current state

The name alone selects a stream's Redis list and metadata. `runId` is used for registration and the metadata can record the latest writer. `test/streamer.test.ts` explicitly supports registration under several runs. The [pinned SDK naming helper](https://github.com/vercel/workflow/blob/5382eb33794c83aafd5fb1131aa88558b7167cf1/packages/core/src/util.ts#L56) converts a run ID to a `strm_…_user` name with an optional encoded namespace. System and abort streams use other forms.

```text
src/streamer.ts:433  async get(_runId: string, name: string, startIndex = 0) {
src/streamer.ts:449  _runId: string,
src/streamer.ts:468  async getInfo(_runId: string, name: string): Promise<StreamInfoResponse> {
src/lua/streams.ts:33  local meta = K.streamMeta(name)
src/lua/streams.ts:46  local registering = state[2] ~= runId
test/streamer.test.ts:440  it('registers the stream under every run id that writes to it', async () => {
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/stream-ownership.test.ts test/streamer.test.ts test/streamer-upstream.test.ts test/lost-reply.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Preserve the SDK global-name contract for trusted raw access. Make a Redis-specific checked access path available to applications. Require the host to authorize the run independently. A run ID, a matching string prefix or membership in one run's set cannot establish exclusive ownership.
- Keep support for system and health streams, read-before-write and writes before run creation. Preserve binary order, negative start indexes, cursor pagination, cancellation, close and replay receipts.
- Do not change existing stream key names, infer sole ownership from the last writer or return any chunk before checking access.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/streamer.ts`, `src/lua/streams.ts`, `src/index.ts`, `src/config.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/streamer.test.ts`, `README.md`.
- **Create** — `test/stream-ownership.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — An HTTP endpoint, end-user identity management, renaming old streams, retroactive deletion and namespace changes in the SDK.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Record trustworthy ownership

Atomically record a sole owner on first write or close of a new user stream. Treat metadata from before this change as unknown. In trusted global mode a different writer permanently marks the name shared. For checked or retention-protected writes, reject conflicting owners before any append. Handle delayed run-ID resolution and concurrent first writers. Reserve a durable marker for protected names and stop incompatible older writers before enabling it.

### 2. Offer checked access

Add a typed Redis World helper for user streams that accepts an already-authorized run and optional namespace, derives the canonical SDK name, and validates exclusive ownership in the same operation as each read. Cover live reads, negative offsets, chunks, info and listing. Fail closed on legacy, shared, mismatched or system names. On the first successful checked read atomically pin the proven exclusive owner before returning bytes. A pending reader waits for a matching first owner and must establish the same pin before delivery. A competing writer that wins before pinning makes the checked read fail. A competing writer that loses must be refused. Recheck on every wake. Forbid raw writes by other runs to protected names.

### 3. Document the boundary and rollout

Explain trusted raw methods and show a checked reader that accepts no caller-controlled raw key. Keep system access internal to trusted SDK code. Describe how to identify ambiguous legacy entries and decline access until ownership is independently established. Downgrading readers must not bypass checks. Keep incompatible callers off protected prefixes.

## Test plan

- Use `test/stream-ownership.test.ts` and `startSignal` from the pattern in `test/streamer.test.ts`. Race two Worlds on the same name. Reproduce trusted sharing and reject an unrelated checked read, info query and continuation. Ensure conflicting protected writes and closes change no bytes or registration.
- Simulate last-writer-only metadata, system streams, an absent run, delayed registration, pending readers, Unicode namespaces, wrong run with a similar ID, a reconnect and a conflicting write between the Redis read and local delivery. Verify no data disclosure and subscription cleanup.
- Keep the shared-registration test and `test/streamer-upstream.test.ts` passing. Compare names with actual SDK-generated user names.

## Done criteria

- [ ] A checked reader cannot retrieve bytes or metadata belonging to another run, even during concurrent writes. Raw SDK compatibility remains covered.
- [ ] Cleanup code can distinguish exclusive, shared and unknown names. The README explains which path is appropriate for a user-facing read.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 011 in the index.

## STOP conditions

Pause any change that would break required global or system-stream behavior or authorize access to an owner that cannot be established. Fail closed for disputed names. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Keep naming parity tests pinned to the SDK. Bytes already delivered to another process cannot be recalled. Deletion must recheck ownership atomically.
