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
  /** hash: run fields, counters `seq` / `seqInBand`, CBOR blobs. */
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
  /** zset (lex): hook ids of a run. */
  runHooks(runId: string): string;
  /** hash: `hook_received` resume dedupe record. */
  resume(runId: string, resumeId: string): string;
  /** hash: tombstone of a hook taken over by a forced claim. */
  claimed(runId: string, hookId: string): string;
  /** string: snapshot envelope. */
  snapshot(runId: string): string;
  /** set: stream names written under a run. */
  runStreams(runId: string): string;

  // Cross-run indexes
  /** zset (lex): every run id. */
  runs(): string;
  runsByStatus(status: string): string;
  runsByName(workflowName: string): string;
  /** zset (lex): run ids of one workflow name in one status. */
  runsByNameStatus(workflowName: string, status: string): string;
  /** zset (lex): every live or retained hook. */
  hooks(): string;
  /** string: hook id → run id. */
  hookId(hookId: string): string;
  /** hash: token owner (`runId`, `hookId`, `retentionUntil`). */
  hookToken(token: string): string;
  /** hash: start-hook admission decision for a candidate run id. */
  startHook(runId: string): string;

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
  /** zset: message id scored by lease expiry ms. */
  queueInflight(): string;
  queueGate(runId: string): string;
  queueGateWaiting(runId: string): string;
  queueIdempotency(key: string): string;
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
    runs: () => `${prefix}:runs`,
    runsByStatus: (status) => `${prefix}:runs:s:${status}`,
    runsByName: (workflowName) => `${prefix}:runs:n:${workflowName}`,
    runsByNameStatus: (workflowName, status) =>
      `${prefix}:runs:ns:${status}:${workflowName}`,
    hooks: () => `${prefix}:hooks`,
    hookId: (hookId) => `${prefix}:hook-id:${hookId}`,
    hookToken: (token) => `${prefix}:hook-token:${token}`,
    startHook: (runId) => `${prefix}:start-hook:${runId}`,
    streamChunks: (name) => `${prefix}:stream:{${name}}:chunks`,
    streamMeta: (name) => `${prefix}:stream:{${name}}:meta`,
    rate: (key) => `${prefix}:rate:${key}`,
    queueMessage: (messageId) => `${prefix}:q:msg:${messageId}`,
    queueDue: () => `${prefix}:q:due`,
    queueInflight: () => `${prefix}:q:inflight`,
    queueGate: (runId) => `${prefix}:q:gate:${runId}`,
    queueGateWaiting: (runId) => `${prefix}:q:gate:${runId}:waiting`,
    queueIdempotency: (key) => `${prefix}:q:idem:${key}`,
    queueAuthKey: () => `${prefix}:queue-auth-key`,
    wakeQueueChannel: () => `${prefix}:wake:q`,
    wakeRunChannel: (runId) => `${prefix}:wake:run:{${runId}}`,
    wakeStreamChannel: (name) => `${prefix}:wake:stream:{${name}}`,
  };
}
