import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import {
  isQueueAuthRefusal,
  QUEUE_AUTH_HEADER,
  QUEUE_AUTH_REFUSED_CODE,
  QUEUE_AUTH_REFUSED_HEADER,
  verifyQueueAuthKey,
} from '@workflow/utils';
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
} from 'vitest';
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

  it('retries after a non-2xx answer, counted', async () => {
    const test = make();
    const { deliveries } = app(test);
    const inner = route;
    let failures = 1;
    route = async (req) => {
      if (failures-- > 0) return new Response('bad gateway', { status: 502 });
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
    await a.close();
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
});
