import { createServer, type IncomingMessage, type Server } from 'node:http';
import {
  type AddressInfo,
  connect,
  createServer as createTcpServer,
  type Socket,
} from 'node:net';
import {
  generateQueueAuthKey,
  isQueueAuthRefusal,
  QUEUE_AUTH_HEADER,
  QUEUE_AUTH_REFUSED_CODE,
  QUEUE_AUTH_REFUSED_HEADER,
  verifyQueueAuthKey,
} from '@workflow/utils';
import { Redis } from 'ioredis';
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  inject,
  it,
  vi,
} from 'vitest';
import { createWorld } from '../src/index.js';
import { createKeys } from '../src/keys.js';
import { MAX_PRECONNECT_FAILURES } from '../src/queue/worker.js';
import { newRunId, uniquePrefix } from './helpers.js';
import {
  createTestQueue,
  type Delivery,
  held,
  PREFIX,
  QUEUE,
  SPEC9,
  storedMessage,
  type TestQueue,
  until,
} from './queue-helpers.js';

type Route = (req: Request) => Promise<Response>;

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'transfer-encoding',
  'content-length',
  'host',
]);

/** Serves `route()` on a real HTTP server, as an app's flow route would be. */
function serve(route: () => Route) {
  return createServer(async (incoming: IncomingMessage, outgoing) => {
    const chunks: Buffer[] = [];
    for await (const chunk of incoming) chunks.push(chunk as Buffer);
    const headers = new Headers();
    for (const [name, value] of Object.entries(incoming.headers)) {
      if (value === undefined || HOP_BY_HOP.has(name)) continue;
      headers.set(name, Array.isArray(value) ? value.join(', ') : value);
    }
    const response = await route()(
      new Request(`http://127.0.0.1${incoming.url}`, {
        method: incoming.method,
        headers,
        body: Buffer.concat(chunks),
      })
    );
    outgoing.writeHead(response.status, Object.fromEntries(response.headers));
    outgoing.end(Buffer.from(await response.arrayBuffer()));
  });
}

async function listen(server: Server, port = 0): Promise<number> {
  await new Promise<void>((resolve) =>
    server.listen(port, '127.0.0.1', resolve)
  );
  return (server.address() as AddressInfo).port;
}

async function stop(server: Server): Promise<void> {
  await new Promise<void>((resolve) => {
    server.close(() => resolve());
    server.closeAllConnections();
  });
}

/**
 * A TCP proxy to the test Redis whose replies stop on `stall()`: commands
 * still reach Redis, their answers never come back.
 */
async function stallingProxy(target: string) {
  const { hostname, port } = new URL(target);
  let stalled = false;
  const sockets = new Set<Socket>();
  const server = createTcpServer((client) => {
    const upstream = connect(Number(port), hostname);
    for (const socket of [client, upstream]) {
      sockets.add(socket);
      socket.on('error', () => {});
      socket.on('close', () => {
        client.destroy();
        upstream.destroy();
      });
    }
    client.pipe(upstream);
    upstream.on('data', (chunk) => {
      if (!stalled) client.write(chunk);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `redis://127.0.0.1:${(server.address() as AddressInfo).port}`,
    stall() {
      stalled = true;
    },
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

/** Timers pending in this process. */
const pendingTimers = () =>
  process.getActiveResourcesInfo().filter((name) => name === 'Timeout').length;

/**
 * The runtime's check before its handler runs (`authorizeQueueDelivery` in
 * `@workflow/core`, which this package does not depend on): the delivery
 * must carry a key a registered key source accepts, else a marked 401.
 */
async function runtimeCheck(req: Request): Promise<Response | undefined> {
  if (await verifyQueueAuthKey(req.headers.get(QUEUE_AUTH_HEADER))) {
    return undefined;
  }
  return Response.json(
    { error: 'Unauthorized queue delivery', code: QUEUE_AUTH_REFUSED_CODE },
    { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
  );
}

const SECRET = 'do-not-log-7f3a9c';

/** Silences console output and returns everything logged, as JSON. */
function captureLogs(): () => string {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  const error = vi.spyOn(console, 'error').mockImplementation(() => {});
  return () => JSON.stringify([...warn.mock.calls, ...error.mock.calls]);
}

describe('queue delivery over HTTP', () => {
  const originalBaseUrl = process.env.WORKFLOW_LOCAL_BASE_URL;
  let server: Server;
  let baseUrl: string;
  let route: Route = async () => Response.json({ ok: true });
  const open: TestQueue[] = [];
  const make = (...args: Parameters<typeof createTestQueue>) => {
    const test = createTestQueue(...args);
    open.push(test);
    return test;
  };

  beforeAll(async () => {
    server = serve(() => route);
    baseUrl = `http://127.0.0.1:${await listen(server)}`;
  });
  beforeEach(() => {
    process.env.WORKFLOW_LOCAL_BASE_URL = baseUrl;
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    await Promise.all(open.splice(0).map((test) => test.close()));
  });
  afterAll(async () => {
    await stop(server);
    if (originalBaseUrl === undefined)
      delete process.env.WORKFLOW_LOCAL_BASE_URL;
    else process.env.WORKFLOW_LOCAL_BASE_URL = originalBaseUrl;
  });

  /** Routes deliveries through the runtime check into `test`'s handler. */
  function app(
    test: TestQueue,
    respond: (delivery: Delivery) => unknown = () => undefined
  ) {
    const deliveries: Delivery[] = [];
    const requests: { path: string; key: string | null }[] = [];
    const handler = test.queue.createQueueHandler(
      PREFIX,
      async (message, meta) => {
        const delivery = { body: message as Record<string, unknown>, ...meta };
        deliveries.push(delivery);
        return respond(delivery);
      }
    );
    route = async (req) => {
      requests.push({
        path: new URL(req.url).pathname,
        key: req.headers.get(QUEUE_AUTH_HEADER),
      });
      return (await runtimeCheck(req)) ?? handler(req);
    };
    return { deliveries, requests };
  }

  it("POSTs to the flow route with the app's key from Redis, never stored with the message", async () => {
    const test = make();
    const { deliveries, requests } = app(test);
    const runId = newRunId();
    const { messageId } = await test.queue.queue(QUEUE, {
      runId,
      runInput: {
        specVersion: SPEC9,
        input: new Uint8Array([7, 8]),
        deploymentId: 'redis',
        workflowName: 'w',
      },
    });
    const stored = await storedMessage(test, messageId!);
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    expect(deliveries[0]).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 1,
      queueName: QUEUE,
    });
    expect((deliveries[0]!.body.runInput as { input: unknown }).input).toEqual(
      new Uint8Array([7, 8])
    );
    const key = await test.ctx.redis.get(test.ctx.keys.queueAuthKey());
    expect(key).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(requests).toEqual([{ path: '/.well-known/workflow/v1/flow', key }]);
    expect(Object.values(stored)).not.toContain(key);
  });

  it('delivers to a registered route instead of the flow route', async () => {
    const test = make();
    const { deliveries, requests } = app(test);
    test.queue.registerRoute(PREFIX, '/api/agent/queue');
    await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    expect(requests[0]!.path).toBe('/api/agent/queue');
  });

  it('is refused by the runtime check without the key or with a forged one', async () => {
    const test = make();
    const { deliveries } = app(test);
    const send = (headers: Record<string, string>) =>
      fetch(`${baseUrl}/.well-known/workflow/v1/flow`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-vqs-queue-name': QUEUE,
          'x-vqs-message-id': 'msg_forged',
          'x-vqs-message-attempt': '1',
          ...headers,
        },
        body: JSON.stringify({ runId: newRunId() }),
      });
    const missing = await send({});
    expect(missing.status).toBe(401);
    expect(isQueueAuthRefusal(missing)).toBe(true);
    const forged = await send({ [QUEUE_AUTH_HEADER]: 'A'.repeat(43) });
    expect(forged.status).toBe(401);
    expect(isQueueAuthRefusal(forged)).toBe(true);
    expect(deliveries).toHaveLength(0);

    // The key another process created in Redis is accepted here: one key
    // per Redis and prefix, created once.
    const other = make({ keyPrefix: test.ctx.keys.prefix });
    await other.queue.start();
    const key = await test.ctx.redis.get(test.ctx.keys.queueAuthKey());
    const accepted = await send({ [QUEUE_AUTH_HEADER]: key! });
    expect(accepted.status).toBe(200);
    expect(deliveries).toHaveLength(1);
  });

  it('keeps one key per prefix, created once', async () => {
    const keyPrefix = uniquePrefix('auth');
    const a = make({ keyPrefix });
    const b = make({ keyPrefix });
    const c = make();
    await Promise.all([a, b, c].map((t) => t.queue.start()));
    const keyOf = (t: TestQueue) => t.ctx.redis.get(t.ctx.keys.queueAuthKey());
    const [ka, kb, kc] = await Promise.all([keyOf(a), keyOf(b), keyOf(c)]);
    expect(ka).toBe(kb);
    expect(ka).not.toBe(kc);
    expect(await verifyQueueAuthKey(ka)).toBe(true);
    expect(await verifyQueueAuthKey(kc)).toBe(true);
  });

  it('retries a delivery the runtime refused without counting it as an attempt', async () => {
    const test = make();
    const { deliveries, requests } = app(test);
    const inner = route;
    let refusals = 1;
    route = async (req) => {
      if (refusals > 0) {
        refusals--;
        requests.push({ path: 'refused', key: null });
        return Response.json(
          { code: QUEUE_AUTH_REFUSED_CODE },
          { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
        );
      }
      return inner(req);
    };
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => storedMessage(test, messageId!),
      (m) => m.authRefusals === '1'
    );
    await until(
      () => deliveries.length,
      (n) => n === 1,
      15_000
    );
    expect(deliveries[0]).toMatchObject({
      messageId,
      attempt: 1,
      deliveryCount: 1,
    });
  }, 20_000);

  it('retries after a non-2xx answer, counted, without logging its body', async () => {
    const logs = captureLogs();
    const test = make();
    const { deliveries } = app(test);
    const inner = route;
    let failures = 1;
    route = async (req) => {
      if (failures-- > 0) {
        return new Response(`bad gateway ${SECRET}`, { status: 502 });
      }
      return inner(req);
    };
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => deliveries.length,
      (n) => n === 1,
      15_000
    );
    expect(deliveries[0]).toMatchObject({
      messageId,
      attempt: 2,
      deliveryCount: 2,
    });
    expect(logs()).toContain('HTTP 502');
    expect(logs()).not.toContain(SECRET);
  }, 20_000);

  it('aborts an in-flight delivery on close and redelivers it from another World with deliveryCount 2', async () => {
    const keyPrefix = uniquePrefix('http');
    const a = make({ keyPrefix });
    const gate = held();
    const { deliveries } = app(a, async (delivery) => {
      if (delivery.deliveryCount === 1) await gate.released;
    });
    const { messageId } = await a.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    // Immediate by default: no drain, no wait for the handler.
    const closingAt = performance.now();
    await a.close();
    expect(performance.now() - closingAt).toBeLessThan(1_000);
    const b = make({ keyPrefix });
    await b.queue.start();
    await until(
      () => deliveries.length,
      (n) => n === 2
    );
    expect(deliveries[1]).toMatchObject({
      messageId,
      attempt: 2,
      deliveryCount: 2,
    });
    gate.release();
    await until(
      () => storedMessage(b, messageId!),
      (m) => Object.keys(m).length === 0
    );
  });

  it('claims nothing while a loopback target refuses connections', async () => {
    const late = serve(() => route);
    // A free port nobody listens on yet.
    const port = await listen(late);
    await stop(late);
    process.env.WORKFLOW_LOCAL_BASE_URL = `http://localhost:${port}`;
    const test = make();
    const { deliveries } = app(test);
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await new Promise((resolve) => setTimeout(resolve, 400));
    expect(await storedMessage(test, messageId!)).toMatchObject({
      deliveries: '0',
      state: 'due',
    });
    const server2 = serve(() => route);
    await listen(server2, port);
    try {
      await until(
        () => deliveries.length,
        (n) => n === 1
      );
      expect(deliveries[0]).toMatchObject({ attempt: 1, deliveryCount: 1 });
    } finally {
      await stop(server2);
    }
  });
  it('retries an HTML 200 as an uncertain failure, pauses the target, and delivers once it is fixed', async () => {
    const logs = captureLogs();
    const test = make();
    const { redis, keys } = test.ctx;
    const { deliveries } = app(test);
    const inner = route;
    let html = true;
    route = async (req) => {
      if (!html) return inner(req);
      return new Response(`<!DOCTYPE html><html>${SECRET}</html>`, {
        status: 200,
        headers: { 'content-type': 'text/html', 'set-cookie': SECRET },
      });
    };
    const { messageId } = await test.queue.queue(QUEUE, {
      runId: newRunId(),
      input: SECRET,
    });
    const stored = await until(
      () => storedMessage(test, messageId!),
      (m) => m.failures === '1'
    );
    expect(stored).toMatchObject({
      state: 'due',
      deliveries: '1',
      lastError: 'malformed_response',
    });
    expect(await redis.hget(keys.queueTargetHold(PREFIX), 'reason')).toBe(
      'malformed_response'
    );
    expect(deliveries).toHaveLength(0);

    html = false;
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0,
      15_000
    );
    expect(deliveries).toHaveLength(1);
    expect(deliveries[0]).toMatchObject({ messageId, attempt: 2 });
    expect(await redis.exists(keys.queueTargetHold(PREFIX))).toBe(0);
    const key = await redis.get(keys.queueAuthKey());
    expect(logs()).toContain('malformed_response');
    expect(logs()).toContain('queue target paused');
    expect(logs()).not.toContain(SECRET);
    expect(logs()).not.toContain(key!);
  }, 20_000);

  it('acknowledges a custom answer only from a route registered as lenient', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const custom = async (req: Request) =>
      (await runtimeCheck(req)) ?? new Response('accepted', { status: 202 });
    const lenient = make();
    lenient.queue.registerRoute(PREFIX, '/api/custom', {
      responses: 'lenient',
    });
    route = custom;
    const { messageId } = await lenient.queue.queue(QUEUE, {
      runId: newRunId(),
    });
    await until(
      () => storedMessage(lenient, messageId!),
      (m) => Object.keys(m).length === 0
    );

    const strict = make();
    strict.queue.registerRoute(PREFIX, '/api/custom');
    const second = await strict.queue.queue(QUEUE, { runId: newRunId() });
    expect(
      await until(
        () => storedMessage(strict, second.messageId!),
        (m) => m.failures === '1'
      )
    ).toMatchObject({ state: 'due', lastError: 'malformed_response' });
    expect(() =>
      strict.queue.registerRoute(PREFIX, '/api/custom', {
        responses: 'loose' as 'lenient',
      })
    ).toThrow(/responses/);
  });

  it('keeps the response policy of a request already sent to the SDK route', async () => {
    captureLogs();
    const test = make();
    const gate = held();
    let entered = false;
    route = async () => {
      entered = true;
      await gate.released;
      return new Response('<html>fallback</html>');
    };
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    try {
      await until(() => entered, Boolean);
      test.queue.registerRoute(PREFIX, '/api/custom', { responses: 'lenient' });
    } finally {
      gate.release();
    }
    expect(
      await until(
        () => storedMessage(test, messageId!),
        (m) => m.failures === '1' || !m.state
      )
    ).toMatchObject({ state: 'due', lastError: 'malformed_response' });
  });

  it('counts a downstream connection failure after entering a registered handler', async () => {
    captureLogs();
    const test = make();
    test.queue.registerHandler(PREFIX, async () => {
      throw new Error('downstream request failed', {
        cause: { code: 'ECONNREFUSED' },
      });
    });
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    expect(
      await until(
        () => storedMessage(test, messageId!),
        (m) => Boolean(m.lastError)
      )
    ).toMatchObject({
      state: 'due',
      deliveries: '1',
      failures: '1',
      lastError: 'transport',
    });
  });

  it.each([500, 200])(
    'does not block on a hanging stream cancellation after HTTP %i',
    async (status) => {
      captureLogs();
      const test = make({ deliveryTimeoutMs: 500 });
      const gate = held();
      let cancelled = false;
      test.queue.registerHandler(
        PREFIX,
        async () =>
          new Response(
            new ReadableStream({
              start(controller) {
                controller.enqueue(new Uint8Array(1024 * 1024 + 1));
              },
              cancel() {
                cancelled = true;
                return gate.released;
              },
            }),
            { status }
          )
      );
      try {
        const { messageId } = await test.queue.queue(QUEUE, {
          runId: newRunId(),
        });
        expect(
          await until(
            () => storedMessage(test, messageId!),
            (m) => m.failures === '1',
            2000
          )
        ).toMatchObject({
          state: 'due',
          lastError: status === 500 ? 'http_error' : 'malformed_response',
        });
        expect(cancelled).toBe(true);
      } finally {
        gate.release();
      }
    }
  );

  it('follows a rotated key at once, uncounted', async () => {
    const test = make();
    await test.queue.start();
    const { deliveries, requests } = app(test);
    const rotated = generateQueueAuthKey();
    await test.ctx.redis.set(test.ctx.keys.queueAuthKey(), rotated);
    const inner = route;
    route = async (req) => {
      if (req.headers.get(QUEUE_AUTH_HEADER) === rotated) return inner(req);
      requests.push({ path: 'refused', key: null });
      return Response.json(
        { code: QUEUE_AUTH_REFUSED_CODE },
        { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
      );
    };
    const { messageId } = await test.queue.queue(QUEUE, { runId: newRunId() });
    await until(
      () => storedMessage(test, messageId!),
      (m) => Object.keys(m).length === 0
    );
    expect(requests.map((r) => r.path)).toEqual([
      'refused',
      '/.well-known/workflow/v1/flow',
    ]);
    expect(deliveries[0]).toMatchObject({ attempt: 1, deliveryCount: 1 });
    expect(
      await test.ctx.redis.exists(test.ctx.keys.queueTargetHold(PREFIX))
    ).toBe(0);
  });

  it('parks after five unchanged-key refusals, spec 9 orchestration included, but keeps a spec 9 step due inside its minimum span', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    vi.spyOn(console, 'error').mockImplementation(() => {});
    route = async () =>
      Response.json(
        { code: QUEUE_AUTH_REFUSED_CODE },
        { status: 401, headers: { [QUEUE_AUTH_REFUSED_HEADER]: '1' } }
      );
    const seeded = async (
      test: TestQueue,
      message: Parameters<TestQueue['queue']['queue']>[1]
    ) => {
      const { messageId } = await test.queue.queue(QUEUE, message, {
        delaySeconds: 1,
      });
      await test.ctx.redis.hset(
        test.ctx.keys.queueMessage(messageId!),
        'authRefusals',
        4
      );
      return messageId!;
    };
    const plain = make();
    const so = make();
    const parkedId = await seeded(plain, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    // A step's execution message, as the runtime sends it.
    const keptId = await seeded(so, {
      runId: newRunId(),
      stepId: 'step_01JSTEP000000000000000000',
      stepName: 'step//./src/workflows/add//add',
      runContext: { deploymentId: 'dpl_test', specVersion: SPEC9 },
    });
    expect(
      await until(
        () => storedMessage(plain, parkedId),
        (m) => m.state === 'parked'
      )
    ).toMatchObject({
      parkedReason: 'auth_refused',
      authRefusals: '5',
      deliveries: '0',
    });
    const kept = await until(
      () => storedMessage(so, keptId),
      (m) => m.authRefusals === '5' && m.state === 'due'
    );
    expect(kept.deliveries).toBe('0');
    expect(await so.ctx.redis.zcard(so.ctx.keys.queueParked())).toBe(0);
    // Paused, not lost: due no earlier than the pause's end.
    const until_ = Number(
      await so.ctx.redis.hget(so.ctx.keys.queueTargetHold(PREFIX), 'until')
    );
    expect(
      Number(await so.ctx.redis.zscore(so.ctx.keys.queueDue(), keptId))
    ).toBeGreaterThanOrEqual(until_);
  }, 20_000);

  it('counts a target that never connects against its own finite budget', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    vi.spyOn(console, 'error').mockImplementation(() => {});
    process.env.WORKFLOW_LOCAL_BASE_URL = 'http://never-connects.invalid:9';
    const test = make();
    const fresh = await test.queue.queue(QUEUE, { runId: newRunId() });
    expect(
      await until(
        () => storedMessage(test, fresh.messageId!),
        (m) => m.connectFailures === '1'
      )
    ).toMatchObject({
      state: 'due',
      deliveries: '0',
      lastError: 'unreachable',
    });

    const { messageId } = await test.queue.queue(
      QUEUE,
      { runId: newRunId() },
      { delaySeconds: 1 }
    );
    await test.ctx.redis.hset(
      test.ctx.keys.queueMessage(messageId!),
      'connectFailures',
      MAX_PRECONNECT_FAILURES - 1
    );
    expect(
      await until(
        () => storedMessage(test, messageId!),
        (m) => m.state === 'parked'
      )
    ).toMatchObject({
      parkedReason: 'unreachable',
      deliveries: '0',
      connectFailures: String(MAX_PRECONNECT_FAILURES),
    });
  });

  it('retries an interrupted answer body as a counted, uncertain failure', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const raw = createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        res.writeHead(200, {
          'content-type': 'application/json',
          'content-length': '64',
        });
        res.write('{"ok":');
        setTimeout(() => res.socket?.destroy(), 20);
      });
    });
    process.env.WORKFLOW_LOCAL_BASE_URL = `http://127.0.0.1:${await listen(raw)}`;
    try {
      const test = make();
      const { messageId } = await test.queue.queue(QUEUE, {
        runId: newRunId(),
      });
      expect(
        await until(
          () => storedMessage(test, messageId!),
          (m) => m.failures === '1'
        )
      ).toMatchObject({
        state: 'due',
        deliveries: '1',
        lastError: 'interrupted',
      });
    } finally {
      await stop(raw);
    }
  });

  it('cuts a hung delivery off at the opt-in deadline as a counted, uncertain failure', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const test = make({ deliveryTimeoutMs: 200 });
    const hang = held();
    const { deliveries } = app(test, () => hang.released);
    try {
      const { messageId } = await test.queue.queue(QUEUE, {
        runId: newRunId(),
      });
      expect(
        await until(
          () => storedMessage(test, messageId!),
          (m) => m.failures === '1'
        )
      ).toMatchObject({ state: 'due', deliveries: '1', lastError: 'deadline' });
      expect(deliveries).toHaveLength(1);
    } finally {
      hang.release();
    }
  });

  it('drains a delivery that finishes before the drain deadline, renewing its lease and claiming nothing new', async () => {
    const keyPrefix = uniquePrefix('http');
    const a = make({
      keyPrefix,
      visibilityTimeoutMs: 600,
      drainTimeoutMs: 10_000,
    });
    const producer = make({ keyPrefix, skipWorkers: true });
    const gate = held();
    const { deliveries } = app(a, () => gate.released);
    const { messageId } = await a.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    await until(
      () => deliveries.length,
      (n) => n === 1
    );
    let closed = false;
    const closing = a.queue.close().then(() => {
      closed = true;
    });
    const later = await producer.queue.queue(QUEUE, { runId: newRunId() });
    // Two lease lengths of draining: renewed, and nothing new claimed.
    await new Promise((resolve) => setTimeout(resolve, 1_200));
    expect(closed).toBe(false);
    expect(deliveries).toHaveLength(1);
    expect(await storedMessage(a, later.messageId!)).toMatchObject({
      state: 'due',
      deliveries: '0',
    });
    gate.release();
    await closing;
    // Acknowledged by the draining World, not given back.
    expect(await storedMessage(a, messageId!)).toEqual({});
    expect(deliveries).toHaveLength(1);
  });

  it('gives back a delivery cut off mid-response by the drain deadline, uncounted, within the drain and one lease', async () => {
    const raw = createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        res.writeHead(200, {
          'content-type': 'application/json',
          'content-length': '64',
        });
        res.write('{"ok":');
      });
    });
    const requests: string[] = [];
    raw.on('request', (req) => requests.push(req.url ?? ''));
    process.env.WORKFLOW_LOCAL_BASE_URL = `http://127.0.0.1:${await listen(raw)}`;
    try {
      const keyPrefix = uniquePrefix('http');
      const a = make({
        keyPrefix,
        visibilityTimeoutMs: 1_000,
        drainTimeoutMs: 300,
      });
      await a.queue.start();
      const { messageId } = await a.queue.queue(QUEUE, { runId: newRunId() });
      await until(
        () => requests.length,
        (n) => n === 1
      );
      const startedAt = performance.now();
      await a.queue.close();
      const elapsed = performance.now() - startedAt;
      expect(elapsed).toBeGreaterThanOrEqual(290);
      expect(elapsed).toBeLessThan(300 + 1_000 + 500);
      expect(await storedMessage(a, messageId!)).toMatchObject({
        state: 'due',
        deliveries: '1',
        failures: '0',
      });
    } finally {
      await stop(raw);
    }
  });

  it('still counts the opt-in delivery deadline while draining', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const test = make({ deliveryTimeoutMs: 200, drainTimeoutMs: 5_000 });
    const hang = held();
    const { deliveries } = app(test, () => hang.released);
    try {
      const { messageId } = await test.queue.queue(QUEUE, {
        runId: newRunId(),
      });
      await until(
        () => deliveries.length,
        (n) => n === 1
      );
      const startedAt = performance.now();
      await test.queue.close();
      // Settled by the deadline, not by the drain's end.
      expect(performance.now() - startedAt).toBeLessThan(2_000);
      expect(await storedMessage(test, messageId!)).toMatchObject({
        state: 'due',
        deliveries: '1',
        failures: '1',
        lastError: 'deadline',
      });
    } finally {
      hang.release();
    }
  });

  it('closes the whole World within the drain and one lease when Redis stops answering, with no timers or rejections left', async () => {
    const logs = captureLogs();
    const proxy = await stallingProxy(inject('redisUrl'));
    const rejections: unknown[] = [];
    const onRejection = (reason: unknown) => rejections.push(reason);
    process.on('unhandledRejection', onRejection);
    const timersBefore = pendingTimers();
    const keyPrefix = uniquePrefix('http');
    const observer = new Redis(inject('redisUrl'));
    try {
      const world = createWorld({
        url: proxy.url,
        keyPrefix,
        pollIntervalMs: 50,
        visibilityTimeoutMs: 1_000,
        drainTimeoutMs: 300,
      });
      const gate = held();
      const handler = world.createQueueHandler(PREFIX, () => gate.released);
      let entered = 0;
      route = async (req) => {
        entered++;
        return (await runtimeCheck(req)) ?? handler(req);
      };
      await world.start();
      const runId = newRunId();
      const { messageId } = await world.queue(QUEUE, {
        runId,
        runSpecVersion: SPEC9,
      });
      await until(
        () => entered,
        (n) => n === 1
      );
      proxy.stall();
      // An acknowledgement, a stream write and claims all wait on Redis.
      gate.release();
      const write = world.streams.write(runId, 'out', 'chunk');
      write.catch(() => {});
      await new Promise((resolve) => setTimeout(resolve, 100));

      const startedAt = performance.now();
      await Promise.all([world.close(), world.close()]);
      const elapsed = performance.now() - startedAt;
      expect(elapsed).toBeLessThan(300 + 1_000 + 500);
      await expect(write).rejects.toThrow();
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(pendingTimers()).toBeLessThanOrEqual(timersBefore);
      expect(rejections).toEqual([]);
      expect(logs()).not.toContain('queue claim failed');

      // Whether the acknowledgement reached Redis before its reply stalled
      // (auto-pipelining may hold it behind an unanswered batch), the
      // message is settled exactly once: by it, or by a successor once the
      // lease lapses.
      const successor = make({ keyPrefix });
      const { deliveries } = app(successor);
      await successor.queue.start();
      await until(
        () => observer.exists(createKeys(keyPrefix).queueMessage(messageId!)),
        (n) => n === 0
      );
      expect(deliveries.map((d) => d.deliveryCount)).toEqual(
        deliveries.length === 0 ? [] : [2]
      );
    } finally {
      process.off('unhandledRejection', onRejection);
      observer.disconnect();
      await proxy.close();
    }
  });

  it('never closes a borrowed connection, even when it stops answering', async () => {
    captureLogs();
    const borrowed = new Redis(inject('redisUrl'), {
      // Not duplicated: the World uses this very connection.
      autoResendUnfulfilledCommands: false,
    });
    try {
      await borrowed.ping();
      const world = createWorld({
        redis: borrowed,
        keyPrefix: uniquePrefix('http'),
        pollIntervalMs: 50,
        visibilityTimeoutMs: 1_000,
        drainTimeoutMs: 200,
      });
      const gate = held();
      const handler = world.createQueueHandler(PREFIX, () => gate.released);
      let entered = 0;
      route = async (req) => {
        entered++;
        return (await runtimeCheck(req)) ?? handler(req);
      };
      await world.start();
      await world.queue(QUEUE, { runId: newRunId() });
      await until(
        () => entered,
        (n) => n === 1
      );
      borrowed.stream.pause();
      gate.release();
      const startedAt = performance.now();
      await world.close();
      expect(performance.now() - startedAt).toBeLessThan(200 + 1_000 + 500);
      borrowed.stream.resume();
      expect(borrowed.status).toBe('ready');
      expect(await borrowed.ping()).toBe('PONG');
    } finally {
      borrowed.disconnect();
    }
  });
});
