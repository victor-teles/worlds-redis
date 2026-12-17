/**
 * Every Redis key and pub/sub channel this World uses, in one place.
 *
 * `P` below is the configured key prefix. Per-run keys carry the `{runId}`
 * hash tag, so a run's keys share a Cluster slot should Cluster support ever
 * be added (it is out of scope: the World needs a single primary, because
 * one script touches per-run and cross-run keys together).
 *
 * Lua scripts build the same names from the prefix with the functions in
 * `lua/keys.ts`; `test/keys.test.ts` checks the two agree.
 */
export interface Keys {
  readonly prefix: string;
  /** Expiring result of one physical enqueue or stream append. */
  receipt(operationId: string): string;

  // Event log and run entity
  /** hash: run fields, optional `queuePrefix`, counters `seq` / `seqInBand`, CBOR blobs. */
  run(runId: string): string;
  /** hash: log slot → event meta JSON written by Lua. */
  events(runId: string): string;
  /** hash: log slot → CBOR `eventData` encoded by Node. */
  eventData(runId: string): string;
  /** list: log slots of one correlation id, ascending. */
  correlation(runId: string, correlationId: string): string;
  /** set: `<type>|<correlationId>` creation dedupe. */
  created(runId: string): string;

  // Child entities
  step(runId: string, stepId: string): string;
  /** zset (lex): step ids of a run. */
  steps(runId: string): string;
  wait(runId: string, waitId: string): string;
  /** set: wait ids of a run. */
  waits(runId: string): string;
  hook(runId: string, hookId: string): string;
  /** zset (lex): hook ids of a run not deleted yet. */
  runHooks(runId: string): string;
  /** hash: `hook_received` resume dedupe record. */
  resume(runId: string, resumeId: string): string;
  /** hash: tombstone of a hook taken over by a forced claim. */
  claimed(runId: string, hookId: string): string;
  /** string: snapshot envelope. */
  snapshot(runId: string): string;
  /** set: stream names written under a run. */
  runStreams(runId: string): string;
  /**
   * hash: the run's orchestration generations (`wgen`, `wgenAt`, `cgen`):
   * work recorded by out-of-band writes, and the work an immediate wake
   * already covers. Recovery wakes a run only when `wgen > cgen`.
   */
  orchestration(runId: string): string;
  /**
   * hash: a finished run's cleanup still in progress (`hook`: the last hook
   * id examined); present only while the run is in `runCleanups()`.
   */
  runCleanup(runId: string): string;
  /**
   * hash: a run's payload expiry and the progress of its physical cleanup
   * (`expiredAt`, `origin`, `phase`, `cursor`, `unresolved`, `done`, and
   * the deletion preflight's `pre*` fields); see `lua/retention.ts`. For a
   * run deleted whole (`lua/run-retention.ts`): `deletedAt` and that
   * deletion's progress, then only `expiredAt` and `deletedAt`: the fence
   * that keeps the id from being created or written again, until it
   * expires (`DELETED_RUN_FENCE_MS`).
   */
  runPurge(runId: string): string;
  /** zset (lex): queue message ids written for the run (`runId` field). */
  runMessages(runId: string): string;
  /** zset (lex): `hook_received` resume ids of the run (`resume()` records). */
  runResumes(runId: string): string;

  // Cross-run indexes
  /** zset (lex): every run id. */
  runs(): string;
  runsByStatus(status: string): string;
  runsByName(workflowName: string): string;
  /** zset (lex): run ids of one workflow name in one status. */
  runsByNameStatus(workflowName: string, status: string): string;
  /**
   * zset (lex): every hook not deleted yet: live, retained, or released
   * and awaiting maintenance (unreadable).
   */
  hooks(): string;
  /** string: hook id → run id. */
  hookId(hookId: string): string;
  /** hash: token owner (`runId`, `hookId`, `retentionUntil`). */
  hookToken(token: string): string;
  /** hash: start-hook admission decision for a candidate run id. */
  startHook(runId: string): string;
  /**
   * zset: retained hooks of finished runs, scored by their retention end
   * (World clock ms); member `["runId","hookId"]` (JSON).
   */
  hookExpiry(): string;
  /** zset: finished runs whose waits and hooks are still being released. */
  runCleanups(): string;
  /**
   * zset: expired runs whose payload copies are still being deleted, scored
   * by when maintenance next looks at them (World clock ms).
   */
  runPurges(): string;
  /** One-time SCAN cursor for messages and resumes predating their run indexes. */
  purgeBackfill(): string;
  /**
   * hash: the resumable pass over `hooks()` that indexes hooks written
   * before `hookExpiry()` existed (`cursor`, `next`).
   */
  hookBackfill(): string;
  /**
   * string: `1` once a process with a deletion setting (`retention` in
   * `config.ts`) ran maintenance; every finish indexes its run from then on
   * (`lua/run-retention.ts`).
   */
  retentionOn(): string;
  /**
   * zset: finished runs whose payloads no deletion setting has examined yet,
   * scored by `completedAt` (World clock ms).
   */
  runsFinished(): string;
  /** zset: finished runs whose payloads are gone and whose records stay, scored by `completedAt`. */
  runsKept(): string;
  /** zset: finished runs a deletion setting looks at again later, scored by when (World clock ms). */
  runsDeferred(): string;
  /** zset: runs whose full deletion has begun (their record is gone), scored by when it began. */
  runsDeleting(): string;
  /**
   * hash: the resumable pass over the terminal status indexes that indexes
   * runs finished by earlier versions (`index`, `cursor`, `next`).
   */
  finishedBackfill(): string;

  // Streams
  streamChunks(name: string): string;
  streamMeta(name: string): string;

  // Rate limits
  /** string: a rate key's `tat` in microseconds, as decimal digits. */
  rate(key: string): string;

  // Queue
  queueMessage(messageId: string): string;
  /** zset: message id scored by visible-at ms. */
  queueDue(): string;
  /** zset: the same visible-at scores, restricted to one queue prefix. */
  queueDueByPrefix(queuePrefix: string): string;
  /** zset: the same visible-at scores, restricted to one deployment. */
  queueDueByDeployment(deploymentId: string): string;
  /** zset: the same visible-at scores, one deployment and one queue prefix. */
  queueDueByDeploymentPrefix(deploymentId: string, queuePrefix: string): string;
  /** string: resumable scan of the canonical due set for legacy messages. */
  queueRepairCursor(): string;
  /**
   * hash: the shared recovery sweep (`owner`, `until`, `cursor`, `upper`, `next`):
   * one coordinator at a time, resumable after its lease lapses.
   */
  queueRecovery(): string;
  /** zset: message id scored by lease expiry ms. */
  queueInflight(): string;
  /** zset: gates with residual FIFO work, scored by next check (Redis ms). */
  queueGateDrains(): string;
  queueGate(runId: string): string;
  queueGateWaiting(runId: string): string;
  queueIdempotency(key: string): string;
  /** zset (lex, score 0): ids of parked messages, waiting for an operator. */
  queueParked(): string;
  /**
   * hash: a delivery target's shared, expiring pause after it kept failing
   * (`until`, `reason`, `level`, `probe`), per queue prefix.
   */
  queueTargetHold(queuePrefix: string): string;
  queueAuthKey(): string;

  // Pub/sub channels: signals only; every listener rereads state.
  wakeQueueChannel(): string;
  /** One run's channel; published when it reaches a terminal status. */
  wakeRunChannel(runId: string): string;
  /**
   * One channel per stream, so a process hears only the streams it reads.
   * Message: the stream name that changed.
   */
  wakeStreamChannel(name: string): string;
}

export function createKeys(prefix: string): Keys {
  const perRun = (runId: string) => `${prefix}:{${runId}}`;
  return {
    prefix,
    receipt: (id) => `${prefix}:receipt:${id}`,
    run: (runId) => `${perRun(runId)}:run`,
    events: (runId) => `${perRun(runId)}:ev`,
    eventData: (runId) => `${perRun(runId)}:evd`,
    correlation: (runId, correlationId) =>
      `${perRun(runId)}:corr:${correlationId}`,
    created: (runId) => `${perRun(runId)}:created`,
    step: (runId, stepId) => `${perRun(runId)}:step:${stepId}`,
    steps: (runId) => `${perRun(runId)}:steps`,
    wait: (runId, waitId) => `${perRun(runId)}:wait:${waitId}`,
    waits: (runId) => `${perRun(runId)}:waits`,
    hook: (runId, hookId) => `${perRun(runId)}:hook:${hookId}`,
    runHooks: (runId) => `${perRun(runId)}:hooks`,
    resume: (runId, resumeId) => `${perRun(runId)}:resume:${resumeId}`,
    claimed: (runId, hookId) => `${perRun(runId)}:claimed:${hookId}`,
    snapshot: (runId) => `${perRun(runId)}:snapshot`,
    runStreams: (runId) => `${perRun(runId)}:streams`,
    orchestration: (runId) => `${perRun(runId)}:orch`,
    runCleanup: (runId) => `${perRun(runId)}:cleanup`,
    runPurge: (runId) => `${perRun(runId)}:purge`,
    runMessages: (runId) => `${perRun(runId)}:msgs`,
    runResumes: (runId) => `${perRun(runId)}:resumes`,
    runs: () => `${prefix}:runs`,
    runsByStatus: (status) => `${prefix}:runs:s:${status}`,
    runsByName: (workflowName) => `${prefix}:runs:n:${workflowName}`,
    runsByNameStatus: (workflowName, status) =>
      `${prefix}:runs:ns:${status}:${workflowName}`,
    hooks: () => `${prefix}:hooks`,
    hookId: (hookId) => `${prefix}:hook-id:${hookId}`,
    hookToken: (token) => `${prefix}:hook-token:${token}`,
    startHook: (runId) => `${prefix}:start-hook:${runId}`,
    hookExpiry: () => `${prefix}:hook-expiry`,
    runCleanups: () => `${prefix}:run-cleanup`,
    purgeBackfill: () => `${prefix}:purge-backfill`,
    runPurges: () => `${prefix}:run-purge`,
    hookBackfill: () => `${prefix}:hook-backfill`,
    retentionOn: () => `${prefix}:retention-on`,
    runsFinished: () => `${prefix}:run-finished`,
    runsKept: () => `${prefix}:run-kept`,
    runsDeferred: () => `${prefix}:run-deferred`,
    runsDeleting: () => `${prefix}:run-deleting`,
    finishedBackfill: () => `${prefix}:finished-backfill`,
    streamChunks: (name) => `${prefix}:stream:{${name}}:chunks`,
    streamMeta: (name) => `${prefix}:stream:{${name}}:meta`,
    rate: (key) => `${prefix}:rate:${key}`,
    queueMessage: (messageId) => `${prefix}:q:msg:${messageId}`,
    queueDue: () => `${prefix}:q:due`,
    queueDueByPrefix: (p) => `${prefix}:q:due:${p}`,
    queueDueByDeployment: (d) => `${prefix}:q:dd:${d}`,
    queueDueByDeploymentPrefix: (d, p) => `${prefix}:q:dd:${d}:${p}`,
    queueRepairCursor: () => `${prefix}:q:repair`,
    queueRecovery: () => `${prefix}:q:recovery`,
    queueInflight: () => `${prefix}:q:inflight`,
    queueGateDrains: () => `${prefix}:q:drains`,
    queueGate: (runId) => `${prefix}:q:gate:${runId}`,
    queueGateWaiting: (runId) => `${prefix}:q:gate:${runId}:waiting`,
    queueIdempotency: (key) => `${prefix}:q:idem:${key}`,
    queueParked: () => `${prefix}:q:parked`,
    queueTargetHold: (p) => `${prefix}:q:hold:${p}`,
    queueAuthKey: () => `${prefix}:queue-auth-key`,
    wakeQueueChannel: () => `${prefix}:wake:q`,
    wakeRunChannel: (runId) => `${prefix}:wake:run:{${runId}}`,
    wakeStreamChannel: (name) => `${prefix}:wake:stream:{${name}}`,
  };
}
