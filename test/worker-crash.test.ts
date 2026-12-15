import { type ChildProcess, fork } from 'node:child_process';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeAll, describe, expect, inject, it } from 'vitest';
import { newRunId, uniquePrefix } from './helpers.js';
import {
  createTestQueue,
  PREFIX,
  QUEUE,
  SPEC9,
  storedMessage,
  type TestQueue,
  until,
} from './queue-helpers.js';

const FIXTURE = fileURLToPath(
  new URL('./fixtures/worker.mjs', import.meta.url)
);
const BUILT = fileURLToPath(new URL('../dist/index.js', import.meta.url));

interface Report {
  type: 'ready' | 'entered' | 'answered' | 'warn';
  messageId?: string;
  attempt?: number;
  deliveryCount?: number;
  text?: string;
  /** When the parent received it, by its monotonic clock. */
  at: number;
}

interface Worker {
  child: ChildProcess;
  reports: Report[];
  /** The first report matching `match`, waiting up to `timeoutMs`. */
  next(match: (report: Report) => boolean, timeoutMs?: number): Promise<Report>;
  exited: Promise<NodeJS.Signals | number | null>;
}

/**
 * Process death with one intact Redis history: compiled workers in child
 * processes, synchronized over IPC, killed with SIGKILL (no `close()`, no
 * release), and a successor that receives no new traffic.
 */
describe('a worker process that dies mid-delivery', () => {
  const children: ChildProcess[] = [];
  const open: TestQueue[] = [];

  beforeAll(() => {
    if (!existsSync(BUILT)) {
      throw new Error('Run `pnpm build` first: this test forks dist/index.js');
    }
  });

  afterEach(async () => {
    for (const child of children.splice(0)) {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
      }
    }
    await Promise.all(open.splice(0).map((test) => test.close()));
  });

  function spawnWorker(
    keyPrefix: string,
    mode: 'ack' | 'hang' | 'stall',
    extra: Record<string, string> = {}
  ): Worker {
    const {
      PORT: _port,
      WORKFLOW_LOCAL_BASE_URL: _baseUrl,
      ...env
    } = process.env;
    const child = fork(FIXTURE, [], {
      env: {
        ...env,
        WORKER_REDIS_URL: inject('redisUrl'),
        WORKER_KEY_PREFIX: keyPrefix,
        WORKER_QUEUE_PREFIX: PREFIX,
        WORKER_VISIBILITY_MS: '700',
        WORKER_MODE: mode,
        ...extra,
      },
      stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
    });
    children.push(child);
    child.stderr?.resume();
    const reports: Report[] = [];
    const waiters = new Set<() => void>();
    child.on('message', (message: Omit<Report, 'at'>) => {
      reports.push({ ...message, at: performance.now() });
      for (const wake of waiters) wake();
    });
    const exited = new Promise<NodeJS.Signals | number | null>((resolve) =>
      child.once('exit', (code, signal) => resolve(signal ?? code))
    );
    const next = (match: (report: Report) => boolean, timeoutMs = 10_000) =>
      new Promise<Report>((resolve, reject) => {
        const check = () => {
          const found = reports.find(match);
          if (!found) return;
          cleanup();
          resolve(found);
        };
        const timer = setTimeout(() => {
          cleanup();
          reject(
            new Error(`No matching report; got ${JSON.stringify(reports)}`)
          );
        }, timeoutMs);
        const cleanup = () => {
          clearTimeout(timer);
          waiters.delete(check);
        };
        waiters.add(check);
        check();
      });
    return { child, reports, next, exited };
  }

  const entered = (messageId: string, deliveryCount: number) => (r: Report) =>
    r.type === 'entered' &&
    r.messageId === messageId &&
    r.deliveryCount === deliveryCount;

  it('redelivers a SIGKILLed worker’s message to a successor once its lease lapses, settled once', async () => {
    const keyPrefix = uniquePrefix('crash');
    const producer = createTestQueue({ keyPrefix, skipWorkers: true });
    open.push(producer);
    const { redis, keys } = producer.ctx;

    const first = spawnWorker(keyPrefix, 'hang');
    await first.next((r) => r.type === 'ready');
    const runId = newRunId();
    const { messageId } = await producer.queue.queue(QUEUE, {
      runId,
      runSpecVersion: SPEC9,
    });
    const id = messageId!;
    const firstEntry = await first.next(entered(id, 1));
    expect(firstEntry).toMatchObject({ attempt: 1 });

    expect(first.child.kill('SIGKILL')).toBe(true);
    expect(await first.exited).toBe('SIGKILL');
    // Nothing gave it back: the dead worker's lease still holds it.
    expect(await storedMessage(producer, id)).toMatchObject({
      state: 'inflight',
      deliveries: '1',
    });

    const successor = spawnWorker(keyPrefix, 'ack');
    const second = await successor.next(entered(id, 2));
    expect(second).toMatchObject({ attempt: 2, deliveryCount: 2 });
    // Not before the 700 ms lease taken just before the first entry lapsed
    // (a positive control once measured 749 ms).
    expect(second.at - firstEntry.at).toBeGreaterThanOrEqual(650);

    await until(
      () => storedMessage(producer, id),
      (m) => Object.keys(m).length === 0
    );
    expect(await redis.zscore(keys.queueInflight(), id)).toBeNull();
    expect(await redis.zscore(keys.queueDue(), id)).toBeNull();
    expect(await redis.exists(keys.queueGate(`${PREFIX}${runId}`))).toBe(0);
    // One settlement: the successor answered once and saw nothing more.
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(
      successor.reports
        .filter((r) => r.type === 'entered')
        .map((r) => r.messageId)
    ).toEqual([id]);
    expect(successor.reports.filter((r) => r.type === 'answered')).toHaveLength(
      1
    );
    expect(successor.reports.some((r) => r.type === 'warn')).toBe(false);
  });

  it('drops the outcome of a worker whose event loop stalled past its lease while a successor took over', async () => {
    const keyPrefix = uniquePrefix('crash');
    const producer = createTestQueue({ keyPrefix, skipWorkers: true });
    open.push(producer);

    const stalled = spawnWorker(keyPrefix, 'stall', {
      WORKER_STALL_MS: '2000',
    });
    await stalled.next((r) => r.type === 'ready');
    const { messageId } = await producer.queue.queue(QUEUE, {
      runId: newRunId(),
      runSpecVersion: SPEC9,
    });
    const id = messageId!;
    await stalled.next(entered(id, 1));

    const successor = spawnWorker(keyPrefix, 'hang');
    await successor.next(entered(id, 2));
    // The stalled worker wakes up holding a stale lease: it must neither
    // settle nor renew it.
    await stalled.next((r) => r.type === 'answered' && r.messageId === id);
    const warning = await stalled.next((r) => r.type === 'warn');
    expect(warning.text).toContain('lease_overdue');
    expect(warning.text).toContain(id);

    await new Promise((resolve) => setTimeout(resolve, 1_000));
    // Still the successor's: renewed by it, not acknowledged or requeued.
    expect(await storedMessage(producer, id)).toMatchObject({
      state: 'inflight',
      deliveries: '2',
      failures: '0',
    });
    expect(
      stalled.reports
        .filter((r) => r.type === 'entered')
        .map((r) => r.messageId)
    ).toEqual([id]);

    // A clean shutdown of the stalled worker gives back nothing it lost.
    stalled.child.send('close');
    expect(await stalled.exited).toBe(0);
    expect(await storedMessage(producer, id)).toMatchObject({
      state: 'inflight',
      deliveries: '2',
    });
  });
});
