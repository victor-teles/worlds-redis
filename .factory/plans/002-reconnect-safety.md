# Plan 002 — Prevent duplicate writes when Redis replies are lost

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/redis.ts src/errors.ts src/queue/queue.ts src/queue/worker.ts src/lua/queue.ts src/streamer.ts src/lua/streams.ts src/storage/events.ts src/lua/events.ts src/operations.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/lost-reply.test.ts test/redis-faults.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P0
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [001](001-redis-world.md) (complete)
- **Category** — bug
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

On Redis 7.0.15 and 8.2.3 a single enqueue with a lost reply produced two concurrent handlers for one ID. Both reported attempt 1 and delivery 1. The same fault repeated a keyed step after acknowledgement and turned a stream batch A, B into A, B, A, B. Disabling automatic resend stopped those duplicates but returned a connection error after commit. A caller needs a safe way to resolve that ambiguity.

## Current state

`createConnections` uses ioredis 6.1.1 defaults for reconnect. `QUEUE_ENQUEUE` checks a live step key, then initializes the message. Acknowledgement removes that key. `src/streamer.ts` groups writes by name and Lua appends each group unconditionally. Follow the binary and text paths in `src/redis.ts` and the lease checks in `src/lua/queue.ts`.

```text
src/redis.ts:240  enableAutoPipelining: true,
src/queue/queue.ts:117  `msg_${generateId()}`,
src/lua/queue.ts:163  if idem ~= '' then
src/lua/queue.ts:173  local h = {'queue', queue, 'prefix', qprefix, 'body', body,
src/lua/queue.ts:110  redis.call('DEL', K.queueIdempotency(idem))
src/lua/streams.ts:43  redis.call('RPUSH', chunks, unpack(ARGV, i, last))
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/lost-reply.test.ts test/queue-lease.test.ts test/streamer.test.ts test/events-log.test.ts test/in-band-fence.test.ts test/hook-resume-dedup.test.ts test/rate-limits.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |

## Implementation rules relevant to this plan

- Keep ESM `.js` imports, binary replies, same-tick pipelining where safe, the explicit `NOSCRIPT` fallback, and separate pub/sub. Never reissue a write just because the socket closed. See [ioredis reconnect behavior](https://github.com/redis/ioredis#auto-reconnect).
- Keep `queue()` returning the SDK message ID. Live idempotency, transport retries and application retries have different lifetimes. A fresh unkeyed call is a new operation. Business effects still require application idempotency.
- Keep the spec 9+ `seqInBand` fence, spec 10 rate decisions, `resumeId` content checks and tagged errors. None alone covers all out-of-band mutations.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/redis.ts`, `src/errors.ts`, `src/queue/queue.ts`, `src/queue/worker.ts`, `src/lua/queue.ts`, `src/streamer.ts`, `src/lua/streams.ts`, `src/storage/events.ts`, `src/lua/events.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `README.md`.
- **Create** — `src/operations.ts`, `test/lost-reply.test.ts`, `test/redis-faults.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — Changes to SDK method signatures, global exactly-once guarantees, Redis Cluster, and worker scheduling policy.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Turn lost replies into deterministic failures

In `test/redis-faults.ts` warm each script, then hold replies on just the sender connection with a test-only socket barrier or loopback proxy. Observe the write on an independent connection, sever the sender, reconnect and count results after recovery. Include a drop before Redis receives the request. Issue each public call once. Bound every wait and tear down in `finally`.

### 2. Separate connection ownership from recovery

Set `autoResendUnfulfilledCommands: false` on owned command clients. Respect injected clients already configured safely. For an unsafe injected client isolate writes on a World-owned duplicate with equivalent DB, credentials, TLS and key behavior. Never mutate or close the original. Cover shutdown and any custom reconnect callback that requests resend. Preserve read recovery and error classification.

### 3. Reconcile the same enqueue and append

Mint a stable operation ID before dispatch and bind it to the request. Reconcile inside the library within that single public call. Only the internal dispatcher can retry with that ID. Use a fixed absolute cutoff checked by Redis before mutation, so a delayed send cannot recreate a write after its receipt expires. For an original request observed as committed while the receipt is still live, the internal retry must return that receipt. A generic disconnect error alone fails this case. For a bounded retry window store a small atomic receipt independent of the live key, including the actual returned ID on deduplication. Check it before any state changes, reject a mismatched operation and expire it after the maximum retry horizon. Bound pending/offline sends too. Use the same rule for each immutable physical stream group, including close, across split and coalesced writes. Cover stateless writes. If using `createWriteSession`, bind `writerId` and `chunkSeq` without treating identical bytes as duplicates.

### 4. Classify the remaining ambiguous operations

For lost claims let the lease recover. Never run a handler from an unconfirmed claim. On lost settle or handoff, reconcile by lease and state or allow expiry. Inspect event, step, hook, snapshot and rate writes. Where no stable proof exists, surface an explicit unknown outcome with safe operation metadata and no automatic replay. Document retry limits, receipt memory costs and how to upgrade all writers. Old clients retain their resend behavior until replaced.

## Test plan

- Use `test/lost-reply.test.ts` with `held` and `until` from `test/queue-helpers.ts`. Disconnect before claim, while the first owner is held, after ACK removed the keyed record and after a live-key duplicate mapped to another ID. Assert one owner, original ID, unchanged schedule and one initial count. A fresh post-ACK keyed send still works.
- Run on both owned and borrowed clients. Verify a usable borrowed connection after close. Lose each stream append reply, exercise a retry through the internal dispatcher and make two legitimate identical writes from concurrent writers. Compare binary chunks, ordering and close with `test/streamer.test.ts`.
- Drop claim, ACK, handoff, out-of-band event, hook resume and rate replies. Check the actual log, counters, reservations and retry result. Deliver a delayed request after its receipt expires and verify rejection without mutation. Exercise a mismatched request, bounded cleanup and a cold script cache.

## Done criteria

- [ ] Repeat the fault matrix against disposable Redis 7.0 and 8.x. No duplicated enqueue or chunk, reset counter, double reservation or unbounded wait occurs.
- [ ] Every ambiguous case returns an evidenced receipt or an explicit unknown outcome. No unconfirmed success is reported.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 002 in the index.

## STOP conditions

Pause the affected path if injected-client settings cannot be preserved safely, a retry can outlive its receipt, or correctness needs a new caller-provided ID in the SDK. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Review every new mutating script for reconnect safety. Receipts only survive as long as the authoritative Redis history. A stale replica can lose both receipt and write.
