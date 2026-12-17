# Performance

Where the time goes, measured with `pnpm bench` (the `@workflow/world-testing`
server running real workflows) and micro-benchmarks, on one laptop with
`redis:7-alpine` in Docker:

- **Round-trips.** A one-step run costs 8 Redis round-trips in total: 5
  `events.create` scripts plus enqueue, claim and ack. Each further step
  costs about 2 (one script per event, one atomic script each).
- **Redis time.** One `events.create` costs about 40 µs of Redis CPU, and one
  Redis core handles about 20k of them per second. In the end-to-end
  benchmark Redis stayed under 25% CPU at about 200 runs/s from 4 app
  processes. The app processes running the workflow code are the
  bottleneck, not the World.
- **Latency.** An unloaded one-step run completes in about 33 ms, compared
  with 28 ms on the Local World, which needs no network.
- **Queue.** Wakes go out over pub/sub, and a full process ignores them. A
  delayed message (a sleep or a retry) wakes consumers at its due time
  instead of waiting for the poll.
- **Streams.** Writes queued behind an in-flight append go out in one
  script call, and each stream has its own wake channel.
- **Fan-out.** The SDK's optional `queueBatch` is not implemented. The SDK
  then publishes a fan-out's step messages as concurrent `queue` calls,
  which auto-pipelining sends in one round trip. A batched script (one call
  per 16 messages) was built and measured in December 2026 on local Redis
  7.0.15 and 8.2.3, then withheld:
  - Publishing alone was faster: 16% for 16 messages and 25% for 64, with
    1 to 3 messages unchanged.
  - End to end the gain was not shown. A workflow with one 64-step fan-out,
    at the SDK's default settings, completed about 1 ms sooner out of 47 ms
    (400 paired runs per mode on each version). The same two servers
    differed by as much on a one-step workflow, which sends no batch.
    Throughput over 20 blocks of 200 runs per mode did not change
    measurably, because the app processes are the bottleneck.
  - Redis commands per 64-step run fell by about 4%.

  `BENCH_FANOUT_SERVER=1` repeats the end-to-end comparison on a build that
  offers the method.
- **Event batches.** `events.createBatch` is implemented. Without it, on a
  spec 10 run the SDK writes a suspension's step and wait events one
  `events.create` at a time, each after the one before, because the in-band
  fence allows one write in flight. With it, a suspension's creations go out
  as one script call (up to 64 events), and run-ahead joins a step's
  outcome with the next step's start. Measured end to end in December 2026
  on local Redis 7.0.15 and 8.2.3, at the SDK's default settings, servers
  with the method against servers without it (8 fresh server pairs per
  version, 800 paired runs per mode each, one run at a time):
  - A run with one 64-step fan-out completed 11% to 12% sooner (6 to 7 ms
    of 55 to 60 ms), ten sequential steps 8% sooner (about 2 ms of 21), and
    three fan-outs of five steps 5% sooner (about 1.4 ms of 29). Each
    interval excluded zero on both versions, and pairs of identical servers
    differed by less than 2.6%.
  - A run with no step or one step did not change.
  - Throughput under load did not fall: the 64-step fan-out moved +3% and
    +5%, within or just outside the noise of identical servers.
  - Redis round trips per 64-step run fell from about 400 to about 350.

  `BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=createBatch` compares servers with
  and without the method.
- **Live events.** The SDK's optional `events.subscribe` is not
  implemented. With it, an orchestrator delivery that waits on a background
  step, a hook or a wait due soon stays alive for up to 5 seconds (the
  SDK's default linger) and reads the outcome from the log as soon as it is
  committed, instead of suspending until the queue wakes its run. A feed
  (a hint on pub/sub, the data read from the log) was built and measured
  end to end in December 2026 on local Redis 7.0.15 and 8.2.3, at the
  SDK's and the World's default settings, then withheld:
  - One run at a time, three fan-outs of five steps completed 7% to 8%
    sooner and ten sequential steps 3% to 8% sooner. A 64-step fan-out was
    6% to 7% slower and a one-step run 4% to 6% slower.
  - Under load it collapsed. With 200 runs started together, three
    fan-outs of five steps fell from about 64 runs per second to 2, and the
    64-step fan-out from 23 to 8, in every server pair. A waiting
    orchestrator keeps its queue slot, so a burst fills all 50 slots of a
    process (`workerConcurrency`) with orchestrators waiting for steps that
    no slot is left to run, until the linger ends. With 500 slots and
    100-run blocks the same build was faster than without the feed (132 to
    139 runs per second against 88 to 116, one server pair).
  - Redis commands per run rose by between a quarter and almost four times (a one-step
    run from 7 to about 26): a subscription reads every event committed
    while it is open, including the delivery's own writes, and every event
    write publishes a hint whether or not anybody listens.

  `BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=subscribe` repeats the comparison
  on a build that offers the method.

Settings that matter:

- **Auto-pipelining.** The connection the World creates turns on ioredis
  `enableAutoPipelining`, which gave about 30% more script calls per second
  and about 40% less Redis CPU per call at high concurrency. A connection
  passed in as `redis` keeps its own settings, so turn it on there too.
- **Latency to Redis.** Every step pays about 2 round-trips, so keep Redis in
  the same region or zone as the app.
- **`workerConcurrency`.** This bounds how many deliveries one process runs
  at once (50 by default). Scale out with more processes; any process can
  deliver any message.

```bash
pnpm bench                                   # 200 runs per scenario, Redis vs Local
BENCH_PROCESSES=4 BENCH_WORLDS=redis pnpm bench
BENCH_DIAGNOSTICS=1 BENCH_WORLDS=redis pnpm bench  # with a diagnostics sink
BENCH_FANOUT=1 BENCH_WORLDS=redis pnpm bench -t 'queue fan-out|report'
BENCH_FANOUT_SERVER=1 BENCH_AB_METHOD=createBatch pnpm bench -t 'A/B'  # end-to-end A/B
BENCH_FOOTPRINT=1 pnpm bench -t footprint    # Redis bytes, CPU and process memory per run
```

## Memory and storage

What a run costs to keep and to execute, measured in December 2026 with
`BENCH_FOOTPRINT=1 pnpm bench -t footprint` on one laptop, local Redis
7.0.15 and 8.2.3, 200 runs per scenario started together, with the
upstream test workflows (payloads of a few dozen bytes). Redis bytes are
`MEMORY USAGE` of every key the run left.

| Run                   | Keys | Redis bytes, default settings | With the settings below | Redis CPU     |
| --------------------- | ---- | ----------------------------- | ----------------------- | ------------- |
| 1 step                | 8    | 5.7 to 6.0 KB                 | 3.8 to 4.1 KB           | 0.5 ms        |
| 3 sequential steps    | 12   | 10 to 11 KB                   | 6.8 to 7.3 KB           | 0.6 ms        |
| 15 sequential steps   | 35   | 37 to 40 KB                   | 24 to 26 KB             | 1.3 to 1.7 ms |
| 3 fan-outs of 5 steps | 51   | 43 to 45 KB                   | 29 to 31 KB             | 3.7 to 4.9 ms |

- **Per step.** A step costs about 2.5 KB with small payloads: its record,
  its events (two or three), and their indexes. One million finished
  15-step runs hold about 40 GB at Redis's default settings.
- **Payloads are stored twice.** A step's input and result are kept in the
  step record and in the event log, and a run's input and output in the run
  record and in the log. One run with four 256 KiB payloads stored 2.13
  times their size. Budget Redis memory at about twice the payload bytes.
- **Nothing expires on its own by default.** A finished run stays whole
  until it is started with zero retention, its data is deleted, or a
  [deletion setting](data.md#deletion-settings) deletes it
  ([data retention and pruning](data.md#data-retention-and-pruning)). Deleting
  data removes payloads, not records: of a 15-step run with small payloads
  it freed 13 KB and kept 24 to 27 KB (17 to 19 KB with the settings below).
  Runs with large payloads free most of their bytes. Without
  `deleteRunAfterMs`, plan capacity for the records of every run ever
  started on the prefix, and prune on a schedule. With it, a deleted run
  keeps one key of about 200 bytes for 30 days and then nothing, and each
  finished run waiting for it costs about 130 bytes of index.
- **Queue messages and receipts** do not accumulate: a delivered message
  is deleted, and receipts expire.

**Redis settings that save memory.** Redis stores a small hash compactly
only while every value is at most 64 bytes (`hash-max-listpack-value`).
Step records, run records and event metadata are just over that, so each
takes two to three times the space it needs. With

```conf
hash-max-listpack-value 1024
hash-max-listpack-entries 64
```

the same runs took 33% to 36% fewer bytes on both versions, with no
measurable change in Redis CPU or throughput. Lowering the entries limit
from its default of 512 matters as much as raising the value limit: a
compact hash is searched linearly, so reading 100 events from a compact
log of 500 cost 240 µs of Redis time instead of 5 µs, and with the limit
at 64 a log longer than that goes back to the fast encoding (reading a
whole compact log of 64 cost 13 µs). The settings are server-wide, so check other data on a shared
Redis. A managed service may fix them.

**The app process.**

- The World keeps nothing per finished run. The test server's heap after a
  garbage collection was 57 to 62 MiB after 20 runs and after 800.
- Under load the process's memory is the SDK replaying workflows, not the
  World. With 200 runs started together the process peaked at 1.6 to 1.9
  GiB of resident memory, and the SDK's Local World peaked the same on the
  one-step scenario (851 MiB against 848 MiB). In an allocation profile of
  the fan-out scenario this package, ioredis and cbor-x made 3% of the
  bytes allocated. One of nine such runs ended with the test server out
  of memory at Node's default heap limit, so give a process that takes
  bursts of fan-out runs a larger heap (`--max-old-space-size`) or put
  more processes behind the queue. Lowering `workerConcurrency` to 10 did
  not lower the peak.
- An idle process costs Redis about 17 commands per second, counting the
  ones its scripts run (the claim poll every 500 ms, maintenance and
  recovery checks): under 0.01% of a Redis core and about 0.02% of an app
  core.
- What the World buffers is bounded: a stream reader holds one batch
  (at most 1,000 chunks or 512 KiB), a stream append carries at most 1 MiB
  of queued writes, and the diagnostics sink at most 256 pending series.
