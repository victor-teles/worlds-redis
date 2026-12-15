import { WorkflowRunNotFoundError } from '@workflow/errors';
import type {
  AttributeChange,
  ExperimentalSetAttributesResult,
  GetWorkflowRunParams,
  ListWorkflowRunsParams,
  Storage,
  WaitForTerminalRunStatusParams,
  WorkflowRun,
  WorkflowRunWithoutData,
} from '@workflow/world';
import {
  ATTRIBUTE_MAX_PER_RUN,
  isTerminalWorkflowRunStatus,
  validateAttributeChanges,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { RUNS_LIST_SOURCE, SET_ATTRIBUTES_SOURCE } from '../lua/runs.js';
import {
  evalScript,
  evalScriptBuffer,
  luaScript,
  unwrapReply,
} from '../redis.js';
import {
  decodeRun,
  type Fields,
  fieldsOf,
  fieldsOfRecord,
  fieldsOfValues,
  filterRun,
  runFieldsFor,
} from './entities.js';
import { createRetentionStorage } from './retention.js';

const RUNS_LIST = luaScript('runs.list', ...RUNS_LIST_SOURCE);
const SET_ATTRIBUTES = luaScript(
  'runs.experimentalSetAttributes',
  ...SET_ATTRIBUTES_SOURCE
);

const RUNS_LIST_LIMIT = 20;

/**
 * `waitForTerminalStatus` rereads the run's status at least this often: the
 * run's wake channel is the fast path, and a lost signal only costs this.
 */
export const RUN_STATUS_POLL_INTERVAL_MS = 1_000;

type RunsStorage = Storage['runs'];
type AnyRun = WorkflowRun | WorkflowRunWithoutData;

export function createRunsStorage(ctx: WorldContext): RunsStorage {
  const { keys, redis } = ctx;

  /**
   * A run's fields: all of them, or without the payloads a trimmed read
   * drops (they are neither fetched nor decoded).
   */
  async function readFields(
    id: string,
    names: readonly string[] | undefined
  ): Promise<Fields | undefined> {
    if (!names) return fieldsOfRecord(await redis.hgetallBuffer(keys.run(id)));
    return fieldsOfValues(
      names,
      await redis.hmgetBuffer(keys.run(id), ...names)
    );
  }

  async function get(id: string, params?: GetWorkflowRunParams) {
    const fields = await readFields(id, runFieldsFor(params?.resolveData));
    if (!fields) throw new WorkflowRunNotFoundError(id);
    return filterRun(decodeRun(id, fields), params?.resolveData);
  }

  async function getMany(
    ids: readonly string[],
    params?: GetWorkflowRunParams
  ) {
    if (ids.length === 0) return [];
    const names = runFieldsFor(params?.resolveData);
    const pipeline = redis.pipeline();
    for (const id of ids) {
      if (names) pipeline.hmgetBuffer(keys.run(id), ...names);
      else pipeline.hgetallBuffer(keys.run(id));
    }
    const replies = (await pipeline.exec()) ?? [];
    return ids.map((id, i) => {
      const [error, reply] = replies[i] ?? [];
      if (error) throw error;
      const fields = names
        ? fieldsOfValues(names, reply as (Buffer | null)[])
        : fieldsOfRecord(reply as Record<string, Buffer>);
      return fields
        ? filterRun(decodeRun(id, fields), params?.resolveData)
        : null;
    });
  }

  async function list(params?: ListWorkflowRunsParams) {
    const statuses =
      params?.status === undefined
        ? undefined
        : Array.isArray(params.status)
          ? params.status
          : [params.status];
    // An empty status list matches no run.
    if (statuses?.length === 0) {
      return { data: [], cursor: null, hasMore: false };
    }
    const limit = Math.max(1, params?.pagination?.limit ?? RUNS_LIST_LIMIT);
    const reply = unwrapReply(
      RUNS_LIST,
      await evalScriptBuffer(
        redis,
        RUNS_LIST,
        [],
        [
          keys.prefix,
          JSON.stringify({
            statuses,
            workflowName: params?.workflowName || undefined,
            cursor: params?.pagination?.cursor || undefined,
            limit,
            // Run ids are ULIDs, so id order is creation order; newest first
            // unless asked otherwise.
            desc: (params?.pagination?.sortOrder ?? 'desc') === 'desc',
            fields: runFieldsFor(params?.resolveData),
          }),
        ]
      )
    );
    const data: AnyRun[] = [];
    for (let i = 1; i < reply.length; i += 2) {
      const runId = String(reply[i]);
      const fields = fieldsOf(reply[i + 1]);
      if (fields) {
        data.push(filterRun(decodeRun(runId, fields), params?.resolveData));
      }
    }
    return {
      data,
      cursor: data.at(-1)?.runId ?? null,
      hasMore: Number(reply[0]) === 1,
    };
  }

  /**
   * Resolves once the run is terminal, or with its latest state once
   * `timeoutMs` passes or `signal` aborts. The run's terminal signal wakes
   * the wait at once; the reread interval covers a lost one. A reread is
   * the status alone; the run is read whole once, to answer.
   */
  async function waitForTerminalStatus(
    id: string,
    params?: WaitForTerminalRunStatusParams
  ) {
    const deadline = Date.now() + (params?.timeoutMs ?? 0);
    // No budget: one read, as get.
    if (deadline <= Date.now()) return get(id, params);
    const signal = params?.signal;
    let signalled = false;
    let wake: (() => void) | undefined;
    const unsubscribe = await ctx.signals.subscribe(
      keys.wakeRunChannel(id),
      () => {
        signalled = true;
        wake?.();
      }
    );
    try {
      for (;;) {
        signalled = false;
        const status = await redis.hget(keys.run(id), 'status');
        if (status === null) throw new WorkflowRunNotFoundError(id);
        if (isTerminalWorkflowRunStatus(status as WorkflowRun['status'])) {
          return get(id, params);
        }
        const remaining = deadline - Date.now();
        if (remaining <= 0 || signal?.aborted) return get(id, params);
        if (signalled) continue;
        await new Promise<void>((resolve) => {
          const done = () => {
            clearTimeout(timer);
            signal?.removeEventListener('abort', done);
            wake = undefined;
            resolve();
          };
          const timer = setTimeout(
            done,
            Math.min(remaining, RUN_STATUS_POLL_INTERVAL_MS)
          );
          signal?.addEventListener('abort', done, { once: true });
          wake = done;
        });
      }
    } finally {
      unsubscribe();
    }
  }

  async function experimentalSetAttributes(
    runId: string,
    changes: AttributeChange[],
    options?: { allowReservedAttributes?: boolean }
  ): Promise<ExperimentalSetAttributesResult> {
    // The post-merge count needs the stored keys: the script checks it.
    validateAttributeChanges(changes, {
      allowReservedAttributes: options?.allowReservedAttributes === true,
    });
    const [attributes] = unwrapReply(
      SET_ATTRIBUTES,
      await evalScript(
        redis,
        SET_ATTRIBUTES,
        [],
        [
          keys.prefix,
          JSON.stringify({
            runId,
            changes,
            attrMax: ATTRIBUTE_MAX_PER_RUN,
            nowMs: ctx.now(),
          }),
        ]
      )
    );
    return { attributes: JSON.parse(String(attributes)) };
  }

  return {
    get: get as RunsStorage['get'],
    getMany: getMany as NonNullable<RunsStorage['getMany']>,
    list: list as RunsStorage['list'],
    waitForTerminalStatus: waitForTerminalStatus as NonNullable<
      RunsStorage['waitForTerminalStatus']
    >,
    experimentalSetAttributes,
    deleteDataMany: createRetentionStorage(ctx).deleteDataMany,
  };
}
