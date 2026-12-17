// A worker process for `test/worker-crash.test.ts` and
// `test/deployment-recovery.test.ts`, on the built package as an app would
// load it. It reports over IPC and never enqueues itself.
//
// Environment: WORKER_REDIS_URL, WORKER_KEY_PREFIX, WORKER_QUEUE_PREFIX,
// WORKER_VISIBILITY_MS and WORKER_MODE: `ack` answers at once, `hang` never
// answers, `stall` blocks the event loop for WORKER_STALL_MS, then answers,
// `complete` writes `run_completed` for the delivered run, then answers.
//
// Optional: WORKER_DEPLOYMENT_ID and WORKER_ROUTING (`strict`) pin the
// process to one build; WORKER_RECOVERY_GRACE_MS and
// WORKER_RECOVERY_INTERVAL_MS tune recovery; WORKER_HTTP=1 delivers over
// HTTP to a server of its own instead of in process.
//
// WORKER_ACTION=commit: writes WORKER_EVENT (JSON) to WORKER_RUN_ID's log,
// reports `committed` and waits to be killed: a producer stopped between
// its write and its send.
//
// WORKER_MODE=orchestrate drives each run as a spec 9 orchestrator does,
// with WORKER_PROGRAM `step` (one background step, then complete) or `wait`
// (one sleep of WORKER_WAIT_MS, then complete). It writes its own events in
// band and sends what the SDK sends after them, following the creator rules
// of `@workflow/core` (`runtime/spec9/creator-rules.ts`): only a delivery
// that is not its message's first (`deliveryCount` above 1) re-sends a
// background step with `step_created` and no `step_started`, and a delivery
// arms the timer only of a wait its own message created (`creatorMessageId`).
// `timer-first` follows pinned spec 9 armWaitsBeforeCreation, with an
// optional after-arm crash. `wait` tests a synthetic commit-first ordering.
// WORKER_CRASH=after-commit reports `committed` after the in-band
// `step_created` or `wait_created`, and waits to be killed before the send.
import { createServer } from 'node:http';
import { createWorld } from '../../dist/index.js';

const env = process.env;
const send = (message) => process.send?.(message);
const prefix = env.WORKER_QUEUE_PREFIX;

// Lease warnings are the evidence the parent needs; keep them sanitized.
const warn = console.warn;
console.warn = (...args) => {
  send({ type: 'warn', text: JSON.stringify(args) });
  warn(...args);
};

const optional = (name) =>
  env[name] === undefined ? undefined : Number(env[name]);

const world = createWorld({
  url: env.WORKER_REDIS_URL,
  keyPrefix: env.WORKER_KEY_PREFIX,
  visibilityTimeoutMs: Number(env.WORKER_VISIBILITY_MS),
  pollIntervalMs: 50,
  ...(env.WORKER_DEPLOYMENT_ID && { deploymentId: env.WORKER_DEPLOYMENT_ID }),
  ...(env.WORKER_ROUTING && { deploymentRouting: env.WORKER_ROUTING }),
  ...(env.WORKER_RECOVERY_GRACE_MS && {
    recoveryGraceMs: optional('WORKER_RECOVERY_GRACE_MS'),
  }),
  ...(env.WORKER_RECOVERY_INTERVAL_MS && {
    recoveryIntervalMs: optional('WORKER_RECOVERY_INTERVAL_MS'),
  }),
});

process.on('message', (message) => {
  if (message !== 'close') return;
  world.close().then(
    () => process.exit(0),
    () => process.exit(1)
  );
});

if (env.WORKER_ACTION === 'commit') {
  await world.events.create(env.WORKER_RUN_ID, JSON.parse(env.WORKER_EVENT));
  send({ type: 'committed' });
  // Killed here, before any send.
  await new Promise(() => {});
}

const queueName = `${prefix}wf`;
const spec = Number(env.WORKER_SPEC ?? '9');
const stepKey = (runId, stepId) => `step:${runId}:${stepId}`;

/** A step's background invocation: its outcome, then its run's wake. */
async function runStep(message) {
  const { runId, stepId } = message;
  await world.events.create(runId, {
    eventType: 'step_started',
    specVersion: spec,
    correlationId: stepId,
  });
  await world.events.create(runId, {
    eventType: 'step_completed',
    specVersion: spec,
    correlationId: stepId,
    eventData: { result: new Uint8Array([7]) },
  });
  await world.queue(queueName, { runId, runSpecVersion: spec });
}

/** One orchestrator delivery of WORKER_PROGRAM, as spec 9 writes and sends it. */
async function orchestrate(message, meta) {
  const { runId } = message;
  const run = await world.runs.get(runId);
  if (run.status !== 'pending' && run.status !== 'running') return;
  const log = await world.events.list({
    runId,
    pagination: { limit: 1000 },
  });
  let seq = log.snapshot.seqInBand;
  const write = async (event) => {
    await world.events.create(
      runId,
      { specVersion: spec, ...event },
      { inBand: true, expectedSeqInBand: seq }
    );
    seq += 1;
  };
  const events = log.data;
  const of = (type, cid) =>
    events.find((e) => e.eventType === type && e.correlationId === cid);
  if (!events.some((e) => e.eventType === 'run_started')) {
    await write({ eventType: 'run_started' });
  }
  const committed = async () => {
    if (env.WORKER_CRASH !== 'after-commit') return;
    send({ type: 'committed', messageId: meta.messageId });
    // Killed here: the commit is durable, its send never happens.
    await new Promise(() => {});
  };
  const complete = () =>
    write({
      eventType: 'run_completed',
      eventData: { output: new Uint8Array([1]) },
    });

  if (env.WORKER_PROGRAM === 'step') {
    const created = of('step_created', 'step_1');
    if (!created) {
      await write({
        eventType: 'step_created',
        correlationId: 'step_1',
        eventData: { stepName: 'add', input: new Uint8Array([1]) },
      });
      await committed();
      await world.queue(
        queueName,
        { runId, stepId: 'step_1', stepName: 'add', runSpecVersion: spec },
        { idempotencyKey: stepKey(runId, 'step_1') }
      );
      return;
    }
    if (of('step_completed', 'step_1')) return complete();
    // `stepsToReenqueue`: a first delivery re-sends nothing.
    if (meta.deliveryCount > 1 && !of('step_started', 'step_1')) {
      await world.queue(
        queueName,
        { runId, stepId: 'step_1', stepName: 'add', runSpecVersion: spec },
        { idempotencyKey: stepKey(runId, 'step_1') }
      );
      send({ type: 'resent', messageId: meta.messageId, stepId: 'step_1' });
    }
    return;
  }

  // WORKER_PROGRAM === 'wait'
  const wait = of('wait_created', 'wait_1');
  const arm = async (resumeAtMs) => {
    await world.queue(
      queueName,
      { runId, runSpecVersion: spec },
      {
        delaySeconds: Math.max(0, (resumeAtMs - Date.now()) / 1000),
        idempotencyKey: `wait:${runId}:wait_1`,
      }
    );
    send({ type: 'armed', messageId: meta.messageId });
  };
  if (!wait) {
    const timerFirst = env.WORKER_PROGRAM === 'timer-first';
    const resumeAtMs = timerFirst
      ? Number(env.WORKER_RESUME_AT)
      : Date.now() + Number(env.WORKER_WAIT_MS ?? '300');
    if (timerFirst) {
      await arm(resumeAtMs);
      if (env.WORKER_CRASH === 'after-arm') await new Promise(() => {});
    }
    await write({
      eventType: 'wait_created',
      correlationId: 'wait_1',
      eventData: {
        resumeAt: new Date(resumeAtMs),
        creatorMessageId: meta.messageId,
      },
    });
    await committed();
    if (!timerFirst) await arm(resumeAtMs);
    return;
  }
  if (of('wait_completed', 'wait_1')) return complete();
  const resumeAtMs = +new Date(wait.eventData.resumeAt);
  if (resumeAtMs <= Date.now()) {
    await write({ eventType: 'wait_completed', correlationId: 'wait_1' });
    return complete();
  }
  // `ownedWaitChains`: only the wait's creator message arms its timer.
  if (wait.eventData.creatorMessageId === meta.messageId) {
    await arm(resumeAtMs);
  }
}

const handler = world.createQueueHandler(prefix, async (message, meta) => {
  send({
    type: 'entered',
    messageId: meta.messageId,
    attempt: meta.attempt,
    deliveryCount: meta.deliveryCount,
    queueName: meta.queueName,
    runId: message.runId,
    stepId: message.stepId,
  });
  if (env.WORKER_MODE === 'orchestrate') {
    if (typeof message.stepId === 'string') await runStep(message);
    else await orchestrate(message, meta);
  }
  if (env.WORKER_MODE === 'hang') await new Promise(() => {});
  if (env.WORKER_MODE === 'stall') {
    const until = performance.now() + Number(env.WORKER_STALL_MS);
    while (performance.now() < until) {
      // Busy: no timer, socket or renewal runs in this process.
    }
  }
  if (env.WORKER_MODE === 'complete' && typeof message.runId === 'string') {
    const run = await world.runs.get(message.runId);
    if (run.status === 'pending' || run.status === 'running') {
      await world.events.create(message.runId, {
        eventType: 'run_completed',
        specVersion: run.specVersion,
        eventData: { output: new Uint8Array([1]) },
      });
    }
  }
  send({ type: 'answered', messageId: meta.messageId });
});

if (env.WORKER_HTTP === '1') {
  // The app's flow route, on this process's own port.
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const headers = new Headers();
    for (const [name, value] of Object.entries(req.headers)) {
      if (typeof value === 'string') headers.set(name, value);
    }
    const response = await handler(
      new Request(`http://localhost${req.url}`, {
        method: 'POST',
        headers,
        body: Buffer.concat(chunks),
      })
    );
    res.writeHead(response.status, { 'content-type': 'application/json' });
    res.end(await response.text());
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  process.env.WORKFLOW_LOCAL_BASE_URL = `http://127.0.0.1:${server.address().port}`;
} else {
  world.registerHandler(prefix, handler);
}

await world.start();
send({ type: 'ready' });
