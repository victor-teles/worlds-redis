import {
  QUEUE_MIN_STEP_KEY_DEDUPE_WINDOW_MS,
  QUEUE_MIN_STEP_REDELIVERY_SPAN_MS,
  type QueuePrefix,
} from '@workflow/world';
import { describe, expect, it } from 'vitest';
import { encodeBody } from '../src/queue/delivery.js';
import {
  createQueueHandler,
  parseHandlerAnswer,
} from '../src/queue/handler.js';
import {
  MAX_DELIVERY_ATTEMPTS,
  MAX_PRECONNECT_FAILURES,
  MAX_QUEUE_AUTH_REFUSALS,
  MAX_UNCOUNTED_KEY_ROTATIONS,
  retryDelayMs,
} from '../src/queue/worker.js';
import { PREFIX, QUEUE } from './queue-helpers.js';

function request(body: unknown, headers: Record<string, string> = {}): Request {
  return new Request('http://localhost/.well-known/workflow/v1/flow', {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-vqs-queue-name': QUEUE,
      'x-vqs-message-id': 'msg_01',
      'x-vqs-message-attempt': '2',
      'x-vqs-message-delivery-count': '3',
      'x-vqs-message-created-at': '2026-12-06T10:00:00.000Z',
      'x-workflow-redis-invocation-started-at': '1765000000000',
      ...headers,
    },
    body: new Uint8Array(encodeBody(body)),
  });
}

describe('the retry backoff (rule 20)', () => {
  it('keeps a failing step message redelivering for at least QUEUE_MIN_STEP_REDELIVERY_SPAN_MS', () => {
    // A message that fails every delivery is given up after its
    // MAX_DELIVERY_ATTEMPTS-th; the waits between them span its life.
    let span = 0;
    for (let failures = 1; failures < MAX_DELIVERY_ATTEMPTS; failures++) {
      span += retryDelayMs(failures);
    }
    expect(span).toBeGreaterThanOrEqual(QUEUE_MIN_STEP_REDELIVERY_SPAN_MS);
  });

  it('is 5 s for the first 32 failures, then doubles up to a minute', () => {
    expect(retryDelayMs(1)).toBe(5_000);
    expect(retryDelayMs(32)).toBe(5_000);
    expect(retryDelayMs(33)).toBe(10_000);
    expect(retryDelayMs(34)).toBe(20_000);
    expect(retryDelayMs(40)).toBe(60_000);
    expect(retryDelayMs(10_000)).toBe(60_000);
  });
});

describe('createQueueHandler', () => {
  const answer = async (result: unknown, body: unknown = { runId: 'r' }) => {
    const response = await createQueueHandler(
      PREFIX,
      async () => result
    )(request(body));
    return { status: response.status, json: await response.json() };
  };

  it('passes the delivery meta and the decoded body, bytes included', async () => {
    let seen: { message: unknown; meta: unknown } | undefined;
    const response = await createQueueHandler(PREFIX, async (message, meta) => {
      seen = { message, meta };
    })(request({ runId: 'r', runInput: { input: new Uint8Array([1, 2]) } }));
    expect(response.status).toBe(200);
    expect(seen?.message).toEqual({
      runId: 'r',
      runInput: { input: new Uint8Array([1, 2]) },
    });
    expect(
      (seen!.message as { runInput: { input: unknown } }).runInput.input
    ).toBeInstanceOf(Uint8Array);
    expect(seen?.meta).toEqual({
      attempt: 2,
      deliveryCount: 3,
      createdAt: new Date('2026-12-06T10:00:00.000Z'),
      invocationStartedAt: 1765000000000,
      queueName: QUEUE,
      messageId: 'msg_01',
    });
  });

  it('maps handler results per rule 17', async () => {
    expect(await answer(undefined)).toEqual({
      status: 200,
      json: { ok: true },
    });
    expect(await answer({ timeoutSeconds: 5 })).toEqual({
      status: 200,
      json: { timeoutSeconds: 5 },
    });
    expect(await answer({ timeoutSeconds: 0 })).toEqual({
      status: 200,
      json: { timeoutSeconds: 0 },
    });
    // Non-finite values are sent explicitly as null, never as 0.
    expect(await answer({ timeoutSeconds: Number.POSITIVE_INFINITY })).toEqual({
      status: 200,
      json: { timeoutSeconds: null },
    });
    expect(await answer({ timeoutSeconds: Number.NaN })).toEqual({
      status: 200,
      json: { timeoutSeconds: null },
    });
    // Not a number: acknowledged.
    expect(await answer({ timeoutSeconds: '5' })).toEqual({
      status: 200,
      json: { ok: true },
    });
    // An invocation's result is response data, never queue control.
    expect(
      await answer({ timeoutSeconds: 5 }, { runId: 'r', invoke: true })
    ).toEqual({ status: 200, json: { result: { timeoutSeconds: 5 } } });
  });

  it('answers 500 when the handler throws', async () => {
    const response = await createQueueHandler(PREFIX, async () => {
      throw new Error('boom');
    })(request({ runId: 'r' }));
    expect(response.status).toBe(500);
    expect(await response.json()).toBe('Error: boom');
  });

  it('refuses a queue name outside its prefix with 400', async () => {
    let called = false;
    const response = await createQueueHandler(
      '__other_wkf_workflow_' as QueuePrefix,
      async () => {
        called = true;
      }
    )(request({ runId: 'r' }));
    expect(response.status).toBe(400);
    expect(called).toBe(false);
  });

  it('refuses a request without valid delivery headers with 400', async () => {
    const response = await createQueueHandler(PREFIX, async () => {})(
      request({ runId: 'r' }, { 'x-vqs-queue-name': 'not-a-queue' })
    );
    expect(response.status).toBe(400);
  });
});

describe('parseHandlerAnswer', () => {
  const message = () => false;
  const invocation = () => true;

  it('reads the protocol a message that is not an invocation gets', () => {
    expect(parseHandlerAnswer('{"ok":true}', message)).toEqual({
      kind: 'ack',
    });
    expect(parseHandlerAnswer('{"timeoutSeconds":0}', message)).toEqual({
      kind: 'timeout',
      seconds: 0,
    });
    expect(parseHandlerAnswer('{"timeoutSeconds":2.5}', message)).toEqual({
      kind: 'timeout',
      seconds: 2.5,
    });
    expect(parseHandlerAnswer('{"timeoutSeconds":null}', message)).toEqual({
      kind: 'non-finite',
    });
  });

  it('refuses HTML, empty, truncated, contradictory and malformed successes', () => {
    const invalid = (text: string, reason: string) =>
      expect(parseHandlerAnswer(text, message), text).toEqual({
        kind: 'invalid',
        reason,
      });
    invalid('<!DOCTYPE html><html><body>Next.js</body></html>', 'not_json');
    invalid('', 'empty');
    invalid('  \n', 'empty');
    invalid('{"ok":tr', 'not_json');
    invalid('not json', 'not_json');
    invalid('null', 'not_object');
    invalid('[{"ok":true}]', 'not_object');
    invalid('"ok"', 'not_object');
    invalid('{}', 'unrecognized');
    invalid('{"ok":false}', 'unrecognized');
    invalid('{"ok":"true"}', 'unrecognized');
    invalid('{"timeoutSeconds":"5"}', 'unrecognized');
    invalid('{"timeoutSeconds":1e308}', 'unrecognized');
    invalid('{"ok":true,"error":"Unauthorized"}', 'contradictory');
    invalid('{"error":"Unauthorized"}', 'unrecognized');
    // A result envelope is invocation data, never an acknowledgement.
    invalid('{"result":1}', 'unrecognized');
    invalid('{"ok":true,"timeoutSeconds":5}', 'contradictory');
    invalid('{"result":1,"timeoutSeconds":1}', 'contradictory');
  });

  it('accepts only a result envelope for an invocation', () => {
    expect(parseHandlerAnswer('{"result":{"a":1}}', invocation)).toEqual({
      kind: 'ack',
    });
    // `Response.json({ result: undefined })` writes `{}`.
    expect(parseHandlerAnswer('{}', invocation)).toEqual({ kind: 'ack' });
    expect(parseHandlerAnswer('{"ok":true}', invocation)).toMatchObject({
      kind: 'invalid',
    });
    expect(
      parseHandlerAnswer('{"timeoutSeconds":5}', invocation)
    ).toMatchObject({ kind: 'invalid' });
    expect(parseHandlerAnswer('<html>', invocation)).toMatchObject({
      kind: 'invalid',
    });
  });

  it('acknowledges unrecognized answers only for a lenient target', () => {
    expect(parseHandlerAnswer('accepted', message, 'lenient')).toEqual({
      kind: 'ack',
    });
    expect(parseHandlerAnswer('', message, 'lenient')).toEqual({
      kind: 'ack',
    });
    // Queue control keeps its meaning.
    expect(
      parseHandlerAnswer('{"timeoutSeconds":3}', message, 'lenient')
    ).toEqual({ kind: 'timeout', seconds: 3 });
    expect(parseHandlerAnswer('accepted', message, 'strict')).toMatchObject({
      kind: 'invalid',
    });
  });

  it('reads every answer createQueueHandler writes as valid', async () => {
    const cases: [unknown, unknown][] = [
      [undefined, { runId: 'r' }],
      [null, { runId: 'r' }],
      [{ timeoutSeconds: 0 }, { runId: 'r' }],
      [{ timeoutSeconds: 7 }, { runId: 'r' }],
      [{ timeoutSeconds: Number.POSITIVE_INFINITY }, { runId: 'r' }],
      [{ timeoutSeconds: '5' }, { runId: 'r' }],
      [undefined, { runId: 'r', invoke: true }],
      [{ timeoutSeconds: 5 }, { runId: 'r', invoke: true }],
      [{ nested: [1, 'two'] }, { runId: 'r', invoke: true }],
    ];
    for (const [result, body] of cases) {
      const response = await createQueueHandler(
        PREFIX,
        async () => result
      )(request(body));
      const answer = parseHandlerAnswer(
        await response.text(),
        () => (body as { invoke?: boolean }).invoke === true
      );
      expect(answer.kind, JSON.stringify([result, body])).not.toBe('invalid');
    }
  });
});

describe('delivery budgets', () => {
  it('keeps the attempt, refusal and pre-connect bounds', () => {
    expect(MAX_DELIVERY_ATTEMPTS).toBe(256);
    expect(MAX_QUEUE_AUTH_REFUSALS).toBe(5);
    expect(MAX_UNCOUNTED_KEY_ROTATIONS).toBe(16);
    expect(MAX_PRECONNECT_FAILURES).toBeGreaterThan(MAX_QUEUE_AUTH_REFUSALS);
  });

  it('spaces the pre-connect budget with the same backoff', () => {
    let span = 0;
    for (let failures = 1; failures < MAX_PRECONNECT_FAILURES; failures++) {
      span += retryDelayMs(failures);
    }
    // Finite, so a target that never comes back parks its messages; a
    // spec 9 message still waits out QUEUE_MIN_STEP_REDELIVERY_SPAN_MS
    // (enforced when parking, see test/queue-parked.test.ts).
    expect(span).toBeGreaterThan(10 * 60_000);
    expect(span).toBeLessThan(24 * 60 * 60_000);
  });

  it('keeps the SDK minimum spans this World relies on', () => {
    expect(QUEUE_MIN_STEP_REDELIVERY_SPAN_MS).toBe(60 * 60 * 1000);
    expect(QUEUE_MIN_STEP_KEY_DEDUPE_WINDOW_MS).toBe(24 * 60 * 60 * 1000);
  });
});
