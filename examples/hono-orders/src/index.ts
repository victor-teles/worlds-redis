import { Hono } from 'hono';
import { getRun, resumeHook, start } from 'workflow/api';
import { HookNotFoundError } from 'workflow/errors';
import {
  type Approval,
  approvalToken,
  fulfillOrder,
  type Order,
  type Progress,
} from '../workflows/fulfill-order.js';

const app = new Hono();

app.onError((error, c) => {
  console.error('[orders]', error);
  return c.json({ error: error.message }, 500);
});

// Start a durable order run. The run is stored in Redis and executed by the
// queue consumers of whichever process claims it.
app.post('/orders', async (c) => {
  const body = await c.req.json<Partial<Order>>();
  if (!body.email || !body.item || !Number.isInteger(body.quantity)) {
    return c.json({ error: 'email, item and quantity are required' }, 400);
  }
  const order: Order = {
    orderId: `ord_${crypto.randomUUID().slice(0, 8)}`,
    email: body.email,
    item: body.item,
    quantity: body.quantity!,
  };
  const run = await start(fulfillOrder, [order]);
  return c.json({ orderId: order.orderId, runId: run.runId }, 202);
});

// Approve or reject an order that is waiting on its hook. A real app would
// authenticate the reviewer here: knowing the token is not authorization.
app.post('/orders/:orderId/approval', async (c) => {
  const body = await c.req.json<Partial<Approval>>();
  const approval: Approval = {
    approved: body.approved === true,
    reviewer: body.reviewer,
  };
  try {
    const hook = await resumeHook(
      approvalToken(c.req.param('orderId')),
      approval
    );
    return c.json({ runId: hook.runId, ...approval });
  } catch (error) {
    if (HookNotFoundError.is(error)) {
      return c.json({ error: 'No order is waiting for approval' }, 404);
    }
    throw error;
  }
});

// The run's status, and its result once it has completed.
app.get('/runs/:runId', async (c) => {
  const run = getRun<Awaited<ReturnType<typeof fulfillOrder>>>(
    c.req.param('runId')
  );
  if (!(await run.exists)) {
    return c.json({ error: 'Run not found' }, 404);
  }
  const status = await run.status;
  const result = status === 'completed' ? await run.returnValue : undefined;
  return c.json({ runId: run.runId, status, result });
});

// The run's progress records as newline-delimited JSON. Records are kept in
// Redis, so this replays from the start and then follows the live run until
// the workflow closes the stream.
app.get('/runs/:runId/progress', async (c) => {
  const run = getRun(c.req.param('runId'));
  if (!(await run.exists)) {
    return c.json({ error: 'Run not found' }, 404);
  }
  const ndjson = run.getReadable<Progress>().pipeThrough(
    new TransformStream<Progress, string>({
      transform(record, controller) {
        controller.enqueue(`${JSON.stringify(record)}\n`);
      },
    })
  );
  return new Response(ndjson.pipeThrough(new TextEncoderStream()), {
    headers: { 'content-type': 'application/x-ndjson' },
  });
});

export default app;
