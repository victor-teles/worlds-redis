# Managing workflow data

- [Hook retention and maintenance](#hook-retention-and-maintenance)
- [Stream ownership and checked reads](#stream-ownership-and-checked-reads)
- [Data retention and pruning](#data-retention-and-pruning)
- [Run encryption](#run-encryption)

## Hook retention and maintenance

A run's waits and hooks stop counting the moment it finishes. A write
to one of its waits answers not found. A hook whose token is not retained
becomes unreadable, its token can be claimed by another run, and a resume
or disposal answers as for a deleted hook. A retained hook stays readable
and keeps its token until `tokenRetentionUntil` (at most 30 days) passes,
judged by the World clock, the calling process's `Date.now()`. Then it
is released the same way. A running run keeps its hooks and tokens
whatever their retention says.

Deleting what was released is bookkeeping, and it runs in bounded pieces
so that no single Lua script holds Redis for long:

- **At the finish.** The finishing write releases at most 100 waits and
  hooks itself. It queues the rest in `<prefix>:run-cleanup`, with the
  run's progress in `<prefix>:{runId}:cleanup`. It indexes each retained
  hook by its retention end in `<prefix>:hook-expiry`.
- **Maintenance.** Every consuming process (workers enabled) runs turns of
  at most 8 scripts, each examining at most 200 items. It continues queued
  releases, deletes retained hooks whose retention ended, backfills
  hooks that no index covers and removes the payload copies of runs whose
  data expired (task `purge`, see
  [data retention](#data-retention-and-pruning)). With a
  [deletion setting](#deletion-settings) it also runs `finishedBackfill`,
  `deleteData` and `deleteRuns`. It repeats every 50 ms while work remains,
  else every 10 seconds. Each script checks the run and the hook again
  before it deletes anything. It removes a token or a hook ID's owner only
  while they still name that hook, so a later owner is never touched.
  Progress lives in Redis, so several processes can run maintenance at
  once, and a process that stops between pages is simply resumed by the
  next.
- **Workers disabled everywhere.** Nothing runs maintenance on its own.
  Call `world.runMaintenance()` periodically, for example from a scheduled
  job, until it returns `status: 'idle'`. Each call is one bounded turn
  that returns its pages (`task`, `examined`, `removed`, and for
  `deleteData` and `deleteRuns` also `unresolved`). `'more'` means
  work remains, and `'stopped'` means the World is closing.
- **Backfill.** Hooks written by earlier versions have no expiry index.
  Maintenance walks `<prefix>:hooks` in pages of 200 from a stored cursor
  (`<prefix>:hook-backfill`). It deletes released hooks of finished runs
  and indexes retained ones. Each completed pass rests for 24 hours.

**Coordinate every event writer when upgrading.** Pause and drain all
processes that can write events on the prefix, including web servers,
hook endpoints and producers with `skipWorkers: true`. Upgrade them together
before resuming writes. Older writers can append a wait completion or a
hook disposal after a run has ended while cleanup is pending. Before
rolling back, stop writes again and use the current version's
`runMaintenance()` until `ZCARD <prefix>:run-cleanup` is zero. Keep the
older writers offline until that check passes.

`hooks.list` examines at most 500 hook IDs per Redis script. It yields
between scripts until it finds a visible next row or reaches the end.
This keeps the dashboard navigable even across thousands of expired
entries. Listing a sparse index may still require many round trips until
maintenance catches up. The public cursor is the last returned hook ID.

In a local fixture, 100 finished runs each retained 100 hooks, 10,000 in
all, and the clock was then moved past every retention. Before this
change, listing one hook took one script of 51–60 ms that returned
nothing, and all 10,000 entries stayed indexed. The same lookup now
took 62–93 ms across 20 bounded batches, with no script over 8.1 ms.
Maintenance deleted every entry in 60 pages in 145–152 ms. A subsequent
list took 0.8–1.2 ms. Finishing one run with 10,000 open waits and 10,000
hooks took a single 112–118 ms script before. The finish now took under
2 ms, followed by 134 maintenance pages with no script over 3.4 ms.
A delivery held under a 300 ms lease during the large finish and cleanup
was acknowledged once with either version. These
samples come from Redis 7.0.15 and 8.2.3 in Docker on one laptop.

## Stream ownership and checked reads

`world.streams` is the SDK's contract: a stream is addressed by its global
name, and the run id only registers the name for `list(runId)`. These
methods are **trusted**. Any run id can read any name, and two runs can write
the same name. Keep them inside SDK code and never pass them a name that a
caller controls.

To read a run's streams for a user, authorize the run in your host first.
Then use `world.checkedStreams`. It takes the authorized run id and an
optional namespace, never a stream name. Checked calls reject empty run IDs,
unpaired surrogates and the Unicode replacement character because distinct
malformed IDs can encode to identical bytes in Redis. It derives the name the way the
SDK's `getWritable({ namespace })` does, and exports that as
`userStreamName(runId, namespace)`. Each read checks ownership in the same
Redis script that reads the bytes:

```ts
import { createWorld, isStreamAccessDenied } from 'better-world-redis';

const world = createWorld();

// `runId` comes from your own authorization check, never from the request.
export async function readRunOutput(runId: string, namespace?: string) {
  try {
    return await world.checkedStreams.get(runId, {
      namespace,
      startIndex: -50,
    });
  } catch (error) {
    if (isStreamAccessDenied(error)) return null; // answer 404
    throw error;
  }
}
```

`checkedStreams` offers `get` (live, negative `startIndex` allowed),
`getChunks` (cursor pages), `getInfo`, `list` (the run's own namespaces) and
`write`, `writeMulti` and `close`. A denial is a `WorkflowWorldError` with code
`STREAM_ACCESS_DENIED` (403) for reads or `STREAM_OWNERSHIP_CONFLICT` (409)
for writes. Its `reason` is for logs and should not be forwarded to users.
System streams, such as abort signals, `strm_…` stream values and health
checks, have no checked path. They stay internal to SDK code.

Each stream's meta hash (`<prefix>:stream:{name}:meta`) records ownership
next to `done` and `runId`:

| Fields                             | State                                 | Checked read                              |
| ---------------------------------- | ------------------------------------- | ----------------------------------------- |
| no `access`, no data               | absent                                | Empty open stream; a live reader waits    |
| `access=exclusive`, `owner`, `len` | exclusive                             | Allowed for `owner` only                  |
| `access=shared`                    | shared                                | Refused                                   |
| `done`/`runId` but no `access`     | unknown (written before this version) | Refused                                   |
| `pinned=1`                         | protected                             | As exclusive, and other runs cannot write |

- The first write or close of a new name records its run id as `owner`.
- A raw write from another run id marks the name `shared`. The name stays
  shared permanently, and the SDK write still succeeds.
- The first successful checked read pins the owner in the same script as
  the read, before any byte is returned. After the pin, writes and closes
  from any other run id are refused before anything changes. A checked
  write also pins the name.
- A pending checked reader waits for the first writer. It rechecks on
  every wake and fails when another run wrote first.
- The ownership check uses the resolved run id. A write whose run id is a
  promise is checked once the promise resolves.
- A marker that this version does not know, such as one written by a newer
  version, refuses both reads and writes.

`world.streamOwnership(name)` reports `absent`, `exclusive`, `shared`,
`unknown` or `unsupported`, with `owner` and `pinned`. It is trusted and
accepts any name, so use it for operators and cleanup only. To find ambiguous
legacy entries, scan `<prefix>:stream:{*}:meta` and look for hashes without
`access`. Leave those streams refused to checked readers. Grant access only
after you establish ownership out of band, for example by copying the bytes
into a new stream with a checked write. The unknown stream keeps the run's
canonical name, so the copy has to go to another namespace of that run. The World never upgrades unknown
streams on its own.

**Rollout.** Versions before this one ignore the markers. They can append to
a pinned name. A checked read notices such an append, because `len` or
`runId` disagrees, and refuses the name as shared. The bytes are still
stored, though. A stream that both versions wrote during the rollout, even
under one run id, is shared for good, so the streams of runs in flight
during the rollout stay refused to checked readers. Upgrade every process that writes streams on a prefix
before you serve checked reads from it. Keep older writers off that prefix
afterwards. Downgrading removes `checkedStreams`, so a downgraded reader can
only use the trusted raw path. Do not downgrade a process that serves user
reads. Bytes that were already delivered cannot be recalled.

## Data retention and pruning

A run started with the attribute `$retention: '0'` (the SDK's
`experimental_retention: 0`) keeps its payloads only while it runs. Only
the literal `'0'` counts (`readRunRetention` from `@workflow/world`). A
missing, malformed or unsupported value, such as `'1d'`, keeps the default
retention, and an unsupported value is logged once. The policy is fixed
when the run is created (the run hash field `retention`). A later
`$retention` change that would reverse it is refused with 409
`RETENTION_FIXED`.

**At the finish.** The script that commits `run_completed`, `run_failed` or
`run_cancelled` also expires the run's payloads, in the same atomic step:

- It stores the status but not the output or error, and stamps `expiredAt`.
- It deletes the run's input, output, error, execution context and dynamic
  workflow code, and its snapshot.
- It queues physical cleanup in `<prefix>:run-purge`.

From that write on, every read path returns the metadata only. This covers
`runs.get`, `list` and `getMany`, `events.get` and `list` (each event keeps
its type, ids and timestamps), steps, hook metadata, streams (closed and
empty) and snapshots (none). `runs.get` returns `expiredAt`, so the SDK
answers `RunExpiredError` for the run's result. Expiry is never undone, and
multi-call responses check expiry after fetching their payloads. A live
reader of a zero-retention stream checks each chunk on demand, and so does
a reader of a stream whose run is not created yet, because that run may
still declare zero retention. A read already served by Redis can still
arrive after the finish. A reader of a run with default retention fetches
ahead while the run is running, up to 1,000 chunks or 512 KiB. If that run
then finishes and its data is deleted on request before the consumer has
taken that batch, the reader still hands the batch out. It holds nothing
fetched after the run finished. Writes that
arrive later store no payload.

- A late `step_completed` or `step_failed` records the step's status only.
- A late stream write is dropped, and a late snapshot is not saved.
- A message enqueued for the run is not written, and a queued one is
  deleted when it is claimed instead of being delivered.

**Physical cleanup.** Maintenance then removes the stored copies in bounded
pages targeting 200 items each. Redis scan counts are hints. Progress is
kept in `<prefix>:{runId}:purge` so another worker can continue. Cleanup
visits the following records in order.

1. Step input, output and error.
2. Hook metadata.
3. Hook resume digests.
4. The run's queue messages (`<prefix>:{runId}:msgs`), including gated and
   parked ones.
5. Its streams.
6. The event payload hash.

The first cleanup on a prefix also rebuilds missing indexes for older
queue messages and hook resumes before step 3. Grant `SCAN` on the primary.
This one-time pass filters by prefix but scans the whole database in pages.
Workers share the cursor in `<prefix>:purge-backfill`. On a large database
a deletion may return `deletion_in_progress` while this runs. Upgrade all
writers before the first cleanup so new records always have index entries.

A handler with a live lease already has the body. Its next heartbeat or
settlement discards the message and releases its gate without another
delivery. If the handler disappears, cleanup checks again after five seconds
and removes the message once its lease lapses. Queue receipts keep only
digests and short replies.

**What stays.** The run, step, event and hook records with their ids,
statuses, timestamps and attributes. A retained hook keeps its token until
`tokenRetentionUntil`, so it still excludes other claimants. A hook resume
keeps its decision but loses its digest, so a repeated `resumeHook()` with
the same `resumeId` returns the committed event.

**Streams need an exclusive owner.** Cleanup deletes a stream's bytes only
when [`stream_ownership`](#stream-ownership-and-checked-reads) reports the
name `exclusive` to the run, checked in the same script as the delete. A
shared, unknown or unsupported name is kept whole and the run's cleanup is
flagged `unresolved`. To keep that case from arising, a zero-retention run
must own its streams from the start:

- Its creation (direct or resilient `run_started`) is refused with 409
  `RETENTION_OWNERSHIP_UNPROVEN`, before anything is written, when its
  default stream or any name written under its id before creation is not
  absent or its own. More than 256 such names also refuses it.
- An absent default name is reserved, empty, in the same script. Its names
  are pinned, so writes from any other run id are refused from then on.
- Its own later writes to a name that is not absent or its own are refused
  (`STREAM_OWNERSHIP_CONFLICT`). Because of the reservation,
  `streams.list(runId)` of such a run includes its default stream even
  before the first write.

**Deleting on request.** `world.runs.deleteDataMany({ runIds })` takes 1–100
unique ids and answers in request order with a summary:

| Outcome           | When                                                                                                   |
| ----------------- | ------------------------------------------------------------------------------------------------------ |
| `deleted`         | This request's deletion completed. Reported once; later calls answer `already_deleted`                 |
| `already_deleted` | The data was gone already: zero retention, or an earlier deletion                                      |
| `skipped`         | The run has not finished (`reason: 'run_not_terminal'`, `status`); nothing changed. Cancel it first    |
| `not_created`     | A start candidate cancelled before its run existed; what it wrote under its id is deleted              |
| `not_found`       | No such run                                                                                            |
| `failed`          | `deletion_in_progress` (retryable): work remains, its progress is stored, and maintenance continues it |
|                   | `stream_ownership_unproven` (not retryable): a stream of the run is not provably its own; see below    |
|                   | `internal_error` (retryable): Redis or a script failed                                                 |

Before it expires anything, a deletion checks every stream name registered
under the run and pins the exclusive ones. If any name is shared, unknown
or unsupported, it answers `failed` with `stream_ownership_unproven` and
the run keeps all its data. Resolve such names out of band (see
[stream ownership](#stream-ownership-and-checked-reads)), then retry.
Every stream written by a version before stream ownership is `unknown`, so
a run from such a version that wrote a stream is refused this way. Once you
have established that a name holds only that run's bytes, remove
`<prefix>:stream:{<name>}:meta` and `<prefix>:stream:{<name>}:chunks`; the
retry then deletes the run's data. A cleanup already flagged `unresolved`
is looked at again on every request and completes once the kept name is
gone. Each
request spends at most 16 bounded scripts on a run. Then it answers
`deletion_in_progress`, and maintenance or the next request finishes the
work.

**Operator pruning.** `scripts/prune.mjs` lists, and with `--apply`
deletes, the payloads of finished runs on one prefix. It needs `dist/`
(`pnpm build`) and reads `WORKFLOW_REDIS_URL` or `--url`:

```sh
# Dry run (the default): counts by state, no writes.
node scripts/prune.mjs --prefix workflow --before 2026-01-01T00:00:00Z
# Delete the payloads of runs finished before the cutoff.
node scripts/prune.mjs --prefix workflow --before 2026-01-01T00:00:00Z --apply
```

`--prefix` is always required, and `--apply` also requires `--before`.
Use a UTC date (`YYYY-MM-DD`) or an ISO timestamp with seconds and an
explicit time zone, such as `2026-01-01T00:00:00Z`.
`--limit` bounds the runs examined per invocation (default 1,000), and the
JSON output's `nextCursor` continues with `--cursor`. The output holds
counts and the cursor, never payloads. It counts `legacyZeroRetention`
runs: runs that asked for `$retention: '0'` before this version, whose data
was kept. Pruning them with a cutoff is the migration step, and nothing
deletes historical data on upgrade. A run from an earlier version that
wrote a stream fails with `stream_ownership_unproven` until that stream is
resolved as described under "Deleting on request"; a run without streams
prunes directly. The exit code is 1 when a deletion
failed. Run it again, or look for `unresolved` runs.

**Upgrade order.** Earlier versions ignore `$retention` and the expiry
marker:

- An older reader can return payloads until physical cleanup finishes.
  An older writer can append to a pinned stream, leaving it `unresolved`.
- An older event writer creates zero-retention runs that keep their data.
- An older worker delivers messages the purge has not reached.
- A message an older producer enqueues after the prefix's first purge is
  not registered under its run until an upgraded worker claims it. If the
  run's data is deleted before that, the deletion can answer `deleted`
  while the message's body is still stored. The body is discarded, unread,
  when the message comes due. A hook resume recorded by an older writer in
  that window keeps its dedupe digest, which is a hash and not the payload.

Upgrade every process on the prefix, including producers with
`skipWorkers: true`, before relying on zero retention. Do not downgrade
afterwards: an older version would accept writes and deliveries for
expired runs, and its unguarded paths would serve whatever cleanup has not
removed yet.

**Backups and replicas.** Deletion removes keys from the live dataset and
nothing else. The primary's own AOF holds the deleted bytes until its next
rewrite, and its RDB file until the next save. Freed memory is not zeroed.
A replica holds them until it has applied the deletion, and one that is cut
off keeps them. `MONITOR` and `SLOWLOG` capture script arguments, which
include payloads, while they are written. RDB and AOF backups still hold
the bytes until they age out. Restoring a backup from before a deletion restores the payloads
too. Test restores before you point readers at them. `expiredAt` and the
cleanup's `doneAt` record logical expiry and physical cleanup separately.

### Deletion settings

By default nothing is deleted on a schedule. Two settings, each off until
you set it, make maintenance delete finished runs a set time after they
finished:

```ts
createWorld({
  retention: {
    deleteDataAfterMs: 7 * 24 * 60 * 60 * 1000, // payloads after 7 days
    deleteRunAfterMs: 30 * 24 * 60 * 60 * 1000, // everything after 30 days
  },
});
```

Or `WORKFLOW_REDIS_DELETE_RUN_DATA_AFTER_MS` and
`WORKFLOW_REDIS_DELETE_RUNS_AFTER_MS`, in milliseconds; an option wins over
its variable. Each is an integer from 60000 (one minute) to
8640000000000000 (the largest offset a JavaScript `Date` holds). The value
is compared with timestamps and is never used as a timer. With both set,
`deleteRunAfterMs` must be at least `deleteDataAfterMs`. A value that is
set but invalid (`7d`, `1e6`, below the minimum) makes `createWorld` throw
instead of turning deletion off or making it delete sooner.

**When a run is due.** Its status is `completed`, `failed` or `cancelled`
and `completedAt + setting <= now`, where `now` is the World clock of the
process running maintenance (its `Date.now()`). The boundary counts as due.
A run that is not finished, or whose `completedAt` is missing or not a
number, is never touched. Every decision is made again in the Lua script
that deletes, from the run's stored status and `completedAt`.

**`deleteDataAfterMs`** deletes the run's payloads, the same way
`runs.deleteDataMany` does and with the same code: the stream check, then
logical expiry (`origin: 'policy'` in the purge record), then physical
cleanup by the `purge` task. Everything listed under "What stays" above
stays. A run whose streams are not provably its own keeps all its data; it
is counted as `unresolved` and looked at again every hour. Once a run's data
is deleted, this setting never looks at it again.

**`deleteRunAfterMs`** deletes everything about the run, in this order,
each step resumable by any process:

1. Its payloads, as above, then their physical cleanup. A delivery holding
   a live lease on one of its messages is waited for.
2. Its waits and hooks. A hook whose token is still retained keeps the
   whole run until `tokenRetentionUntil`, because the token must keep
   excluding other claimants. The payloads are already gone by then.
3. Its streams that are exclusively its own. A stream name that names the
   run but is not provably its own keeps the whole run, counted as
   `unresolved` and looked at again every hour. Resolve it as described
   under "Deleting on request".
4. The run's record and its entries in the run indexes, in one script.
   From this point the run reads as one that never existed.
5. Its remaining keys, in pages: event log, correlation lists, steps,
   resumes, hooks and their indexes.

What a deleted run leaves is its purge record, `<prefix>:{runId}:purge`,
cut down to `expiredAt` and `deletedAt`, for 30 days. While it is there, a
writer that still holds the id (a step that outlived its run, a retried
start) is refused, as in the table below, instead of writing keys nothing
would delete. Redis expires the record 30 days after the deletion; from
then on no key of the prefix names the run, and its id reads and is written
as one that was never used. The full key-by-key list is in
`src/lua/run-retention.ts`. Other
runs' own records can still name a deleted run: a run whose hook the
deleted run force-claimed keeps its `claimed` record and `hook_disposed`
event, and payloads can hold run ids.

After deletion, while that record lasts:

| Call                                                                                         | Answer                                                            |
| -------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `runs.get`, `events.create` (`step_*`, `hook_*`, `wait_*`, `run_failed`, `run_cancelled`, …) | `WorkflowRunNotFoundError`; nothing written                       |
| `runs.list`, `hooks.list`                                                                    | The run and its hooks are not listed                              |
| `hooks.get`, `hooks.getByToken`                                                              | Not found                                                         |
| `events.create` `run_created`, resilient `run_started`                                       | 409 `START_HOOK_CANDIDATE_CANCELLED`: the id is not created again |
| `runs.deleteDataMany`                                                                        | `not_found`                                                       |
| A stream write, a snapshot                                                                   | Dropped, as for a run whose data expired                          |
| `queue()` for the run                                                                        | Not stored; a queued message is discarded when claimed            |

Whatever reads a run after it finished must do so within the setting: a
caller that asks for a result (`getRun(id).returnValue`), a dashboard, a
parent that awaits a child. After `deleteDataAfterMs` the run's input and
result are gone; after `deleteRunAfterMs` the run is, and the read gets not
found. Set each longer than the slowest of those readers.

**Enabling deletes old runs at once.** The first maintenance turn with a
setting indexes every finished run already on the prefix
(`finishedBackfill`, in pages) and deletes the ones older than the setting
straight away. To see what that is, use `scripts/prune.mjs` without
`--apply` first, or start with a long setting and shorten it.

**Every process that runs maintenance deletes by its own setting.** In a
fleet, the shortest setting of any process that runs maintenance wins.
A process without a setting deletes nothing but still indexes the runs it
finishes once any process has turned a setting on, so mixed fleets find
every run. Give every process the same values. A process logs one line
when its maintenance starts deleting, naming its settings. With workers
disabled everywhere, deletion happens only when you call
`world.runMaintenance()`.

To stop deleting, remove the settings from every process. Finishes keep
adding an entry to `<prefix>:run-finished` while `<prefix>:retention-on`
exists: once no process has a setting and `ZCARD <prefix>:run-deleting` is
zero, delete `retention-on`, `run-finished`, `run-kept` and `run-deferred`.

**Watching it.** With a [diagnostics sink](operations.md#health-and-diagnostics):
`maintenance.removed` with `task` `deleteData` (runs whose payloads were
deleted) and `deleteRuns` (runs deleted whole), `maintenance.pages`, and
`maintenance.unresolved` (runs kept for a stream). In Redis:
`ZRANGE <prefix>:run-finished 0 0 WITHSCORES` is the oldest finish not yet
handled, `ZCARD <prefix>:run-deferred` counts runs waiting for a retained
hook, a live delivery or a stream, and `ZCARD <prefix>:run-deleting` counts
deletions past step 4.

**Cost.** Measured with `BENCH_FOOTPRINT=1 BENCH_FOOTPRINT_RETENTION=on
pnpm bench -t footprint` against the same bench with the setting off, Redis
7.0.15 and 8.2.3, one laptop:

- With no process ever having a setting, a finish runs one more `EXISTS`
  and stores nothing.
- On, with nothing due: each finished run has an entry in
  `<prefix>:run-finished`, 126 to 134 bytes per run in an index of 2,000
  runs (97 to 165 bytes in the bench scenarios). The `EXISTS` and `ZADD`
  commands of the finish took a median of 3.2 µs per finish (7.0.15) and
  4.6 µs (8.2.3), against 2.5 µs and 3.0 µs for the `EXISTS` calls the
  finish makes with it off; the whole finish script varied from 50 to
  200 µs between rounds either way. An idle process went from 17 to 19
  Redis commands per second.
- A run whose data `deleteDataAfterMs` deleted moves to an entry of the
  same kind in `<prefix>:run-kept`, which stays until `deleteRunAfterMs`
  deletes the run (for good, with `deleteDataAfterMs` alone).
- After `deleteRunAfterMs`, a run keeps one key for 30 days: 200 bytes
  (7.0.15) or 176 bytes (8.2.3), against 24 to 27 KB kept by deleting the
  data of a 15-step run. After the 30 days it keeps nothing.

## Run encryption

Off by default. When it is configured, the World gives the Workflow SDK one
32-byte key per run (`getEncryptionKeyForRun`, both overloads). The SDK
then encrypts and authenticates the payloads it serializes with
AES-256-GCM, and Redis stores ciphertext. The World does not encrypt
anything itself, and the key and its secrets are never written to Redis.

**What is encrypted.** The fields the SDK serializes: workflow input and
return value, step input and output, hook metadata and hook payloads,
stream chunks, and run errors. The test suite starts real runs on two
World processes and searches Redis for unique markers in each of these
fields. It finds none for encrypted runs and finds all of them for
plaintext runs.

**What stays readable.** Everything the World needs to route and order
work: run, step, event, hook, stream and message ids, workflow and step
names, statuses, timestamps, deployment ids, attributes (including
`$retention`), hook tokens, stream names, queue message bodies, event types
and correlation ids, error codes, the run's `executionContext` (trace
context and SDK feature flags), snapshot metadata, the run's public key,
and the size and timing of every payload. Everything a process without the
key provider writes is plaintext too. Encryption is not access control. Every process that holds the
ring can read every run.

**Configuration.** Pass `encryption` to `createWorld()`, or set all three
`WORKFLOW_REDIS_ENCRYPTION_*` variables. The SDK creates its own World by
calling this package's `createWorld()` without arguments, so an app that
lets the SDK load the World (`WORKFLOW_TARGET_WORLD`) must use the
variables. The `encryption` option reaches only a World you construct and
hand to the SDK yourself. If only some of the variables are set, or one is
set but blank, the World refuses to start: an empty value is what a failed
secret lookup produces, so it never means "off". Leave all three unset only
on a prefix that never had encrypted runs. Once encrypted runs exist there
is no off switch: a process without the settings is one of the
incompatible processes described below. Startup errors name key
versions and digests, never a secret, and never a field name the schedule
or `keys` should not have, because a misplaced secret would be printed.

- `schedule`: the key schedule. It is not secret. It has a `domain`, which
  is bound into every key and must never change, an `activationAt`, and the
  ordered `versions`. Each version has an `id`, an `effectiveAt`, a `check`,
  and an optional `retired`.
- `scheduleSha256`: `runKeyScheduleSha256(schedule)`. Pin it with the
  deployment configuration, not next to the schedule source. A schedule
  with an entry dropped, moved or changed does not match it.
- `keys`: the secret ring, mapping each version id that is not retired to
  at least 32 random bytes (raw or standard base64). It must have one entry
  per such version and no other entries. Each secret must match its
  version's `check`.

`createWorld()` validates all of this. It throws `RunEncryptionError`
(`ENCRYPTION_CONFIG_INVALID`) for a malformed schedule, a duplicate or
unordered version, a digest mismatch, or a missing, extra, reused, short
or wrong secret. The SDK's world loader replaces that error with a generic
"Invalid target world module", so the World also logs the reason to
stderr. Messages name versions, run ids and digests, never key material.

To create a schedule, generate each secret in your secret manager and
compute its check and the digest with the exported helpers:

```ts
import { runKeyCheck, runKeyScheduleSha256 } from 'better-world-redis';

// `secret` comes from your secret manager; never from source or Redis.
const schedule = {
  format: 'better-world-redis/run-key-schedule@1',
  domain: 'my-app-production',
  activationAt: '2027-02-01T00:00:00Z',
  versions: [
    {
      id: 'k2027a',
      effectiveAt: '2027-02-01T00:00:00Z',
      check: runKeyCheck(secret, {
        domain: 'my-app-production',
        version: 'k2027a',
      }),
    },
  ],
};
const scheduleSha256 = runKeyScheduleSha256(schedule);
```

**How a key is selected.** Only the run id and the schedule decide. Wall
time, the deployment and the call site do not. `start()` mints the run id
as `wrun_` and a ULID, and the ULID encodes the run's creation time:

- A run created before `activationAt` has no key. It is a plaintext run.
- A later run uses the last version whose `effectiveAt` is not after its
  creation time.
- Its key is `HKDF-SHA-256(IKM = the version's secret, salt =
  "better-world-redis/run-key/v1", info = "better-world-redis/run-key/v1"
  0x00 "run" 0x00 domain 0x00 version 0x00 runId, L = 32)`, with every
  string in UTF-8. A version's `check` is the same construction with
  `"key-check"` in place of `"run"`, the run id left out, and `L = 16`.

So every process resolves the same key before the run exists, during
replay and from a stream reader. A run id that is not `wrun_` followed by
an uppercase ULID is refused (`ENCRYPTION_RUN_ID_INVALID`), never treated as
plaintext. A run whose version is retired is refused too
(`ENCRYPTION_KEY_RETIRED`).

**Activation.**

1. Choose an `activationAt` far enough ahead to cover the whole deploy
   plus the largest clock skew between processes.
2. Deploy the key-aware build with the schedule, the digest and the
   complete ring to every process on the prefix before that time. This
   includes producers with `skipWorkers: true`, CLIs and observability
   readers.
3. Make sure no other build still runs on the prefix. The next paragraph
   explains why.

Runs created before activation stay plaintext and keep replaying
normally. The SDK reads plaintext payloads with a key present.

**Incompatible processes.** Reject them before cutover. The World cannot
protect against them:

- A build without the key provider runs an encrypted run's first delivery
  without a key. The SDK fails the run (`run_failed`,
  `RuntimeDecryptionError`) instead of continuing in plaintext.
- A build without the key provider that starts runs stores their input in
  plaintext.
- A process whose schedule lacks the newest version selects the previous
  one. It fails the run and stores the run's error under the wrong key, so
  the error can no longer be read.

The suite covers the first case. The last one was seen in a development
run. In every case the run stays failed after the process is replaced.
Only runs that the process never touched recover.

**Rotation.** Add a version with a future `effectiveAt`, its `check` and
its secret. Recompute the digest, and roll the new schedule, digest and
ring out to every process before that time. A process that is still on
the old schedule at that time creates the third case above. Keep every
earlier version.

**Retirement.** Remove a version only after every run that uses it, its
retained data and every backup that holds that data have expired or been
deleted. Then mark it `retired: true`, remove its secret, and roll out the
new digest. The newest version cannot be retired. After maintenance has
purged a [zero-retention](#data-retention-and-pruning) run, it needs no key:
its result reads as `RunExpiredError` even with its version retired.
Retained runs of a retired version fail with `ENCRYPTION_KEY_RETIRED`.

**Rollback.** Roll back only to a key-aware build that has the same
schedule and every version that is still needed. Never roll back to a
build without the key provider after activation.

**Clock skew.** A run's version comes from the clock of the process that
started it. A process whose clock is slow can create plaintext runs just
after activation, or runs on the previous version just after a rotation.
Every process still agrees on that choice, so such runs stay readable.
Keep clocks synchronized and leave a margin around each boundary.

**Secrets, loss and recovery.** Keep the ring in a server-side secret
store, and pass it through the environment or the `encryption` option
only. The World holds the secrets in memory and never writes them to
Redis, to its configuration, to errors or to logs. If a version's secret
is lost, every retained run of that version, in Redis and in every
backup, cannot be read again. Include the ring in restore drills: a
restored backup needs every version its runs use. Encryption does not
shorten retention. Backups still hold ciphertext until they age out.
Review the SDK's serialization after each upgrade, because the encrypted
fields are the SDK's choice.
