import { WorkflowWorldError } from '@workflow/errors';
import type {
  GetStepParams,
  ListWorkflowRunStepsParams,
  Step,
  StepWithoutData,
  Storage,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { decodeStep, fieldsOfRecord, filterStep } from './entities.js';

const STEPS_LIST_LIMIT = 20;

type StepsStorage = Storage['steps'];

export function createStepsStorage(ctx: WorldContext): StepsStorage {
  const { keys, redis } = ctx;

  /**
   * Whether the run expired, read after the step fields: expiry is never
   * undone, so fields read before an unset answer were readable then.
   */
  async function get(runId: string, stepId: string, params?: GetStepParams) {
    const [[fieldsError, record], [expiredError, expired]] = ((await redis
      .pipeline()
      .hgetallBuffer(keys.step(runId, stepId))
      .hexists(keys.run(runId), 'expiredAt')
      .exec()) ?? []) as [Error | null, unknown][];
    if (fieldsError) throw fieldsError;
    if (expiredError) throw expiredError;
    const fields = fieldsOfRecord(record as Record<string, Buffer>);
    if (!fields) throw new WorkflowWorldError(`Step not found: ${stepId}`);
    return filterStep(
      decodeStep(runId, stepId, fields, Number(expired) === 1),
      params?.resolveData
    );
  }

  async function list(params: ListWorkflowRunStepsParams) {
    const limit = Math.max(1, params.pagination?.limit ?? STEPS_LIST_LIMIT);
    const cursor = params.pagination?.cursor;
    // Step ids are `step_<ulid>`, so id order is creation order; newest
    // first unless asked otherwise.
    const desc = (params.pagination?.sortOrder ?? 'desc') === 'desc';
    const index = keys.steps(params.runId);
    const ids = desc
      ? await redis.zrevrangebylex(
          index,
          cursor ? `(${cursor}` : '+',
          '-',
          'LIMIT',
          0,
          limit + 1
        )
      : await redis.zrangebylex(
          index,
          cursor ? `(${cursor}` : '-',
          '+',
          'LIMIT',
          0,
          limit + 1
        );
    const pageIds = ids.slice(0, limit);
    const pipeline = redis.pipeline();
    for (const stepId of pageIds) {
      pipeline.hgetallBuffer(keys.step(params.runId, stepId));
    }
    // After the fields, as in get().
    pipeline.hexists(keys.run(params.runId), 'expiredAt');
    const replies = pageIds.length > 0 ? ((await pipeline.exec()) ?? []) : [];
    const [expiredError, expiredReply] = replies[pageIds.length] ?? [];
    if (expiredError) throw expiredError;
    const expired = Number(expiredReply) === 1;
    const data: (Step | StepWithoutData)[] = [];
    pageIds.forEach((stepId, i) => {
      const [error, record] = replies[i] ?? [];
      if (error) throw error;
      const fields = fieldsOfRecord(record as Record<string, Buffer>);
      if (fields) {
        data.push(
          filterStep(
            decodeStep(params.runId, stepId, fields, expired),
            params.resolveData
          )
        );
      }
    });
    return {
      data,
      cursor: pageIds.at(-1) ?? null,
      hasMore: ids.length > limit,
    };
  }

  return {
    get: get as StepsStorage['get'],
    list: list as StepsStorage['list'],
  };
}
