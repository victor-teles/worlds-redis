import { HookNotFoundError } from '@workflow/errors';
import type {
  GetHookParams,
  Hook,
  ListHooksParams,
  PaginatedResponse,
  Storage,
} from '@workflow/world';
import type { WorldContext } from '../context.js';
import { HOOK_READS_SOURCE } from '../lua/hooks.js';
import { evalScriptBuffer, luaScript, unwrapReply } from '../redis.js';
import { decodeHook, fieldsOf, filterHook } from './entities.js';

const HOOK_READS = luaScript('hooks.read', ...HOOK_READS_SOURCE);

const HOOKS_LIST_LIMIT = 100;

/**
 * Hook reads run in Lua, so whether a hook is readable is decided by the
 * same function that decides whether its token is live (`lua/storage.ts`).
 */
export function createHooksStorage(ctx: WorldContext): Storage['hooks'] {
  const { keys, redis } = ctx;

  async function read(request: Record<string, unknown>): Promise<unknown[]> {
    return unwrapReply(
      HOOK_READS,
      await evalScriptBuffer(
        redis,
        HOOK_READS,
        [],
        [keys.prefix, JSON.stringify({ ...request, nowMs: ctx.now() })]
      )
    );
  }

  async function get(hookId: string, params?: GetHookParams): Promise<Hook> {
    const [runId, flat] = await read({ op: 'get', hookId });
    const fields = fieldsOf(flat);
    if (runId === undefined || !fields) throw new HookNotFoundError(hookId);
    return filterHook(
      decodeHook(String(runId), hookId, fields),
      params?.resolveData
    );
  }

  async function getByToken(
    token: string,
    params?: GetHookParams
  ): Promise<Hook> {
    const [runId, hookId, flat] = await read({ op: 'byToken', token });
    const fields = fieldsOf(flat);
    if (runId === undefined || !fields) throw new HookNotFoundError(token);
    return filterHook(
      decodeHook(String(runId), String(hookId), fields),
      params?.resolveData
    );
  }

  async function list(
    params: ListHooksParams
  ): Promise<PaginatedResponse<Hook>> {
    const limit = Math.max(1, params.pagination?.limit ?? HOOKS_LIST_LIMIT);
    const reply = await read({
      op: 'list',
      runId: params.runId || undefined,
      cursor: params.pagination?.cursor || undefined,
      limit,
      desc: params.pagination?.sortOrder === 'desc',
    });
    const data: Hook[] = [];
    for (let i = 1; i < reply.length; i += 3) {
      const fields = fieldsOf(reply[i + 2]);
      if (!fields) continue;
      data.push(
        filterHook(
          decodeHook(String(reply[i]), String(reply[i + 1]), fields),
          params.resolveData
        )
      );
    }
    return {
      data,
      cursor: data.at(-1)?.hookId ?? null,
      hasMore: Number(reply[0]) === 1,
    };
  }

  return { get, getByToken, list };
}
