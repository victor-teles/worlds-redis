import {
  createHook,
  experimental_rateLimit,
  FatalError,
  getWritable,
  sleep,
} from 'workflow';

export type Order = {
  orderId: string;
  email: string;
  item: string;
  quantity: number;
};

export type Approval = {
  approved: boolean;
  reviewer?: string;
};

export type Progress = {
  stage:
    | 'reserved'
    | 'awaiting-approval'
    | 'approved'
    | 'rejected'
    | 'expired'
    | 'charged'
    | 'shipped'
    | 'failed';
  detail: string;
  at: string;
};

export type OrderResult = {
  orderId: string;
  status: 'shipped' | 'rejected' | 'expired';
  chargeId?: string;
  trackingNumber?: string;
};

/** The hook token a reviewer resumes to approve or reject an order. */
export function approvalToken(orderId: string): string {
  return `order-approval:${orderId}`;
}

/**
 * Reserve stock, wait for a person to approve, charge, wait for the
 * warehouse, ship. Every `await` below is durable: the run's state lives in
 * Redis, so the server can restart at any point and the run continues.
 */
export async function fulfillOrder(order: Order): Promise<OrderResult> {
  'use workflow';

  try {
    return await processOrder(order);
  } catch (error) {
    await report('failed', String(error));
    throw error;
  } finally {
    // Readers of the progress stream wait until it is closed.
    await closeProgress();
  }
}

async function processOrder(order: Order): Promise<OrderResult> {
  const reservationId = await reserveInventory(order);

  // Suspend until someone calls `resumeHook(approvalToken(orderId), ...)`,
  // or give up after two minutes. A suspended run uses no process: it is a
  // hook record and a delayed queue message in Redis.
  using hook = createHook<Approval>({ token: approvalToken(order.orderId) });
  await report('awaiting-approval', `POST /orders/${order.orderId}/approval`);
  const decision = await Promise.race([
    hook,
    sleep('2m').then(() => 'timeout' as const),
  ]);

  if (decision === 'timeout' || !decision.approved) {
    const status = decision === 'timeout' ? 'expired' : 'rejected';
    await releaseInventory(reservationId);
    await report(status, `reservation ${reservationId} released`);
    return { orderId: order.orderId, status };
  }
  await report('approved', `by ${decision.reviewer ?? 'anonymous'}`);

  // At most 2 charges per second across every run and every process that
  // shares this Redis. A run over the limit sleeps until its slot.
  await experimental_rateLimit({ key: 'payments', limit: 2, period: '1s' });
  const chargeId = await chargePayment(order);

  // Give the warehouse time to pick and pack.
  await sleep('10s');
  const trackingNumber = await shipOrder(order);

  return {
    orderId: order.orderId,
    status: 'shipped',
    chargeId,
    trackingNumber,
  };
}

// ---------------------------------------------------------------------------
// Steps: plain Node.js, retried on error, each result recorded once.
// ---------------------------------------------------------------------------

async function reserveInventory(order: Order): Promise<string> {
  'use step';

  if (order.quantity > 10) {
    // Not worth retrying: no amount of retries makes stock appear.
    throw new FatalError(`Only 10 ${order.item} left in stock`);
  }
  const reservationId = `res_${crypto.randomUUID().slice(0, 8)}`;
  await report('reserved', `${order.quantity} x ${order.item}`);
  return reservationId;
}

async function releaseInventory(reservationId: string): Promise<void> {
  'use step';

  console.log(`[orders] released ${reservationId}`);
}

async function chargePayment(order: Order): Promise<string> {
  'use step';

  // A flaky payment provider: the step is retried until it succeeds.
  if (Math.random() < 0.3) {
    throw new Error('Payment provider timed out');
  }
  const chargeId = `ch_${crypto.randomUUID().slice(0, 8)}`;
  await report('charged', `${chargeId} for ${order.email}`);
  return chargeId;
}

async function shipOrder(order: Order): Promise<string> {
  'use step';

  const trackingNumber = `TRK${Date.now().toString(36).toUpperCase()}`;
  await report('shipped', `${order.item} via ${trackingNumber}`);
  return trackingNumber;
}

/** Appends one progress record to the run's stream (kept in Redis). */
async function report(stage: Progress['stage'], detail: string) {
  'use step';

  const writer = getWritable<Progress>().getWriter();
  await writer.write({ stage, detail, at: new Date().toISOString() });
  writer.releaseLock();
}

async function closeProgress() {
  'use step';

  await getWritable<Progress>().close();
}
