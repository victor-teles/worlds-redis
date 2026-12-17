# Plan 005 — Validate delivery responses and recover exhausted messages

> **Executor instructions** — Read through the stop conditions before editing. Adapt details to current code, preserve the contracts below, fix regressions and rerun affected checks. Keep the index row current unless a coordinator owns it.
>
> **Drift check** — Run `git status --short` and `git diff --stat f499bcf -- src/config.ts src/index.ts src/queue/handler.ts src/queue/delivery.ts src/queue/worker.ts src/queue/queue.ts src/queue/parked.ts src/lua/queue.ts src/keys.ts src/lua/keys.ts test/keys.test.ts test/queue-handler.test.ts test/queue-http.test.ts test/queue-parked.test.ts README.md .factory/plans/README.md`. The baseline was clean before the planning files. Expect prerequisite edits. Inspect untracked paths too and reconcile drift before changing behavior.

## Status

- **Priority** — P0
- **Effort** — L
- **Risk** — HIGH
- **Depends on** — [004](004-pending-wakes.md)
- **Category** — bug
- **Planned at** — `f499bcf285f15f29ebca705b4354618c48f91eeb65daec412fd52f7a3a825e46`, 2026-12-13

## Why this matters

A loopback HTTP 200 with HTML caused an ACK. Five marked authentication refusals also removed a message after about 20 seconds. Both runs stayed pending with no due or in-flight entry. Startup cannot reconstruct every payload. Operators need visible failures and a controlled way to resume delivery.

## Current state

`parseHandlerAnswer` treats unrecognized bodies as success, including a case asserted by `test/queue-handler.test.ts`. `drop` settles as ACK. Transport exceptions bypass `retryOrDrop`. Model real request tests on `serve` and `runtimeCheck` in `test/queue-http.test.ts`. The worker prefers a registered handler, then a registered route, then the SDK flow URL.

```text
src/queue/handler.ts:57  /** Reads a 2xx answer's body. Anything unrecognized acknowledges. */
src/queue/handler.ts:63  return { kind: 'ack' };
src/queue/worker.ts:62  export const MAX_DELIVERY_ATTEMPTS = 256;
src/queue/worker.ts:65  export const MAX_QUEUE_AUTH_REFUSALS = 5;
src/queue/worker.ts:422  await settle(QUEUE_ACK, message, ['0', MAX_COALESCED_RERUNS, 0]);
src/queue/worker.ts:487  await requeue(
src/queue/worker.ts:506  if (message.authRefusals + 1 >= MAX_QUEUE_AUTH_REFUSALS) {
```

## Commands you will need

Run from the repository root with Node 24 and pnpm 11.28.11. Install with `pnpm install --frozen-lockfile` if needed. Use isolated test prefixes. Set `WORKFLOW_REDIS_URL` only for a disposable service or unset it for the Docker fixture in `test/global-setup.ts`.

| Check | Command | Expected result |
| --- | --- | --- |
| Static checks and package | `pnpm lint && pnpm typecheck && pnpm build` | Exit 0 and fresh `dist` |
| Focused checks after build | `pnpm exec vitest run test/queue-handler.test.ts test/queue-http.test.ts test/queue-parked.test.ts test/queue-delivery.test.ts test/queue-lease.test.ts test/gate-recovery.test.ts test/lost-reply.test.ts test/keys.test.ts` | All intended cases run and pass |
| Full suite | `pnpm test` | Green spec 8, 9 and 10 lanes with no new skips |
| Real SDK responses | `pnpm e2e -- --app nextjs-turbopack --vm node --lane prod` | The packed package delivers flow responses without false failures |

## Implementation rules relevant to this plan

- Preserve `queueAuthMode: 'loopback'` and key reload. Keep the SDK's one-hour minimum step redelivery span and 24-hour minimum live step-key window from `@workflow/world`. Count a genuine retry above the previous delivery. Keep clearly pre-connect failures and marked authentication refusals uncounted.
- Keep an automatic delivery deadline disabled by default for long steps. Any configured timeout is an uncertain execution result. Redact response bodies, auth keys, headers, URLs with credentials and payloads from logs and listings.
- Use the existing due indexes and gate transfer helper. Keep work on one Redis primary and administrative access inside the trusted application.
- Keep key names prefix-scoped and identical in `src/keys.ts` and `src/lua/keys.ts`. Extend `test/keys.test.ts`. Validate before writes because a Lua error can leave earlier writes in Redis.

## Scope

- **May modify** — `src/config.ts`, `src/index.ts`, `src/queue/handler.ts`, `src/queue/delivery.ts`, `src/queue/worker.ts`, `src/queue/queue.ts`, `src/lua/queue.ts`, `src/keys.ts`, `src/lua/keys.ts`, `test/keys.test.ts`, `test/queue-handler.test.ts`, `test/queue-http.test.ts`, `README.md`.
- **Create** — `src/queue/parked.ts`, `test/queue-parked.test.ts`.
- **Status only** — `.factory/plans/README.md`.
- **Outside scope** — An HTTP admin endpoint, public dashboard, new invoke capability, content-based deduplication or automatic redrive of parked records.

## Git workflow

Use the assigned checkout (planned on `t3/production-readiness`). Preserve unrelated edits. Staging, commits, pushes, PRs, publishing and deployments require separate authorization.

## Steps

### 1. Separate protocol validation from transport success

For built-in delivery accept the tested SDK acknowledgement `{ok:true}`, valid numeric `timeoutSeconds` with existing zero and nonzero semantics, and the null sentinel for 900 seconds. Accept result envelopes only for invocation messages. Verify actual SDK responses including serialization of undefined results. Treat HTML, empty, truncated, contradictory and malformed successes as failures. Preserve intentional custom responses through explicit per-prefix compatibility for registered targets. Keep the default flow strict.

### 2. Unify failure decisions

Classify transport, malformed response, negative HTTP, auth refusal, key rotation, handler timeout and shutdown separately. Keep the 256 counted-attempt limit and 5 unchanged-key refusals, retain bounded rotation retries and avoid endless transport loops. Preserve automatic SDK retries for explicit handler failures, retry requests and confirmed pre-connect failures. Count repeated pre-connect failures against a separate finite transport budget using the same backoff and minimum step span. Treat interrupted replies, malformed successes and opted-in deadlines as failed deliveries with uncertain effects. Retry the same ID under the normal counted budget, then park for reconciliation. For spec 9+ steps enforce the minimum redelivery span before parking for any exhaustion reason, including persistent refusals. Pause a misconfigured target between probes during that span and keep the step discoverable. Test the elapsed-time floor separately from the attempt caps. On persistent target misconfiguration apply shared, expiring backoff scoped to that target, allow one recovery probe and emit a sanitized alert. Healthy targets must continue. Bound response buffering. Distinguish close cancellation from an optional delivery deadline.

### 3. Park work atomically

Under the exact lease move exhausted messages to an indexed parked state with protected body, original ID, timing, headers, live key, reason, generation and counters. Never persist the injected auth secret. Leave no live lease or due member and release the gate through its pending-wake path. Keep exclusive ownership of a live step key while parked, including beyond 24 hours. Preserve durable inspectability across restart. Alert on backlog and prohibit silent expiry.

### 4. Provide a trusted recovery operation

Add Redis-specific paginated metadata listing and redrive by ID plus parked generation. Validate run eligibility where known, key ownership and exact state in Lua. Return one transition for concurrent or repeated requests. Preserve historical counters and start a separate finite retry budget, recovering the same message once. Document how to fix the target, verify uncertain effects, redrive, and drain parked work before downgrade.

## Test plan

- Extend `test/queue-handler.test.ts` and `test/queue-http.test.ts` with malformed and valid bodies, a custom response, key rotation, five unchanged refusals, never-connected, interrupted body, hung route and a repaired target. Verify response secrets never appear in diagnostics.
- In `test/queue-parked.test.ts` seed just below each cap. Race stale leases and concurrent redrives, restart, lose a reply, and queue a wake during parking. Assert stable ID, counters, dedupe ownership, healthy-prefix progress and exactly one effective recovery.
- Exercise real loopback HTTP with fake credentials scoped to test Redis. Use Redis state barriers for delivery timing and test retry arithmetic separately like `test/queue-handler.test.ts`. Run the packed SDK check with network access, the pinned upstream toolchain and a dedicated Redis fixture.

## Done criteria

- [ ] HTML and authentication failures leave recoverable work. Only valid success can clear it. No parked record can be claimed directly.
- [ ] A fixed target completes one redrive and stale replay requests cannot affect a later generation. Real SDK delivery and custom compatibility both pass.
- [ ] The commands above pass. Record tested versions, results and evidence limits.
- [ ] Review `git diff --check`, staged and unstaged diffs, and `git status --short` including new files. Confirm scope and update row 005 in the index.

## STOP conditions

Pause the affected path if real SDK responses cannot be distinguished from invalid fallback responses without changing the public delivery protocol, or if recovery would bypass authorization or discard protected input. Report the specific blocker and continue unaffected checks.

## Maintenance notes

Check parked copies on every retention change. Keep reason codes small and stable for operational alerts. Redrive can repeat an external effect after an ambiguous transport failure.
