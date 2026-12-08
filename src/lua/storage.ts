/**
 * Lua shared by every storage script, prepended after `LUA_KEYS`.
 *
 * Constants from `@workflow/world` are baked into the script source here
 * (`luaLiteral`), never restated by hand and never shipped per call: a
 * create decodes its request JSON on every call, and a constant table there
 * costs a decode and a rebuild each time.
 *
 * Scripts answer with tagged replies (`{ 'ok', ... }` or `{ 'err', code,
 * message, extrasJson }`, see `unwrapReply` in `redis.ts`) and never call
 * `error()` for an expected refusal: Redis does not roll back a script that
 * fails midway, so every refusal is returned before the first write.
 */
import { TERMINAL_WORKFLOW_RUN_STATUSES } from '@workflow/world';
import { LUA_KEYS } from './keys.js';

type LuaValue =
  | string
  | number
  | boolean
  | readonly LuaValue[]
  | { readonly [key: string]: LuaValue };

const LUA_PLAIN_STRING = /^[\x20-\x7e]*$/;
const LUA_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * A JSON-like value as Lua source: strings (printable ASCII), integers,
 * booleans, arrays and plain objects. Anything else throws at module load.
 */
export function luaLiteral(value: LuaValue): string {
  if (typeof value === 'string') {
    if (!LUA_PLAIN_STRING.test(value)) {
      throw new Error(`Cannot bake ${JSON.stringify(value)} into Lua`);
    }
    return `'${value.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`;
  }
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) {
      throw new Error(`Cannot bake ${value} into Lua`);
    }
    return String(value);
  }
  if (typeof value === 'boolean') return String(value);
  if (Array.isArray(value)) {
    return `{ ${value.map((v) => luaLiteral(v as LuaValue)).join(', ')} }`;
  }
  const entries = Object.entries(value as Record<string, LuaValue>).map(
    ([key, v]) =>
      `${LUA_NAME.test(key) ? key : `[${luaLiteral(key)}]`} = ${luaLiteral(v)}`
  );
  return `{ ${entries.join(', ')} }`;
}

/** A list of strings as a Lua set literal (`{ ['a'] = true, ... }`). */
export function luaSet(values: readonly string[]): string {
  return `{ ${values.map((v) => `[${luaLiteral(v)}] = true`).join(', ')} }`;
}

/**
 * `LUA_KEYS` with only the key functions `sources` call. A script runs its
 * whole chunk on every call, so every function it defines is a closure
 * built per call; the key builders it never calls are dropped.
 */
export function luaKeysFor(...sources: string[]): string {
  const used = sources.join('\n');
  return LUA_KEYS.split('\n')
    .filter((line) => {
      const name = /^function K\.([A-Za-z_]\w*)\(/.exec(line)?.[1];
      return (
        name === undefined || name === 'init' || used.includes(`K.${name}(`)
      );
    })
    .join('\n');
}

export const LUA_STORAGE = `
local S = {}

-- TERMINAL_WORKFLOW_RUN_STATUSES, baked in.
S.TERMINAL_RUN = ${luaSet(TERMINAL_WORKFLOW_RUN_STATUSES)}

-- A refusal reply. Extras must hold no microsecond value (cjson keeps 14
-- significant digits).
function S.err(code, message, extras)
  if extras ~= nil then return { 'err', code, message, cjson.encode(extras) } end
  return { 'err', code, message }
end

-- A number as decimal digits: tostring() switches to exponent notation.
function S.num(n)
  return string.format('%.0f', n)
end

function S.present(value)
  return value ~= nil and value ~= cjson.null
end

-- HGETALL as a table, or nil when the key does not exist.
function S.hash(key)
  local flat = redis.call('HGETALL', key)
  if #flat == 0 then return nil end
  local t = {}
  for i = 1, #flat, 2 do t[flat[i]] = flat[i + 1] end
  return t
end

-- The one test of whether a hook token is live: its owner's run exists and
-- has not ended, or the token's retention is still in the future. A token
-- that is not live is free; whoever looks it up next clears it.
--
-- An owner with no run is a start-hook candidate admitted without its run
-- (a state this World's one-script admission never leaves, but the contract
-- defines): it holds the token until its orphan bound, unless fenced.
function S.token_is_live(ownerRunId, retentionUntil, nowMs)
  local status = redis.call('HGET', K.run(ownerRunId), 'status')
  if not status then
    local d = redis.call('HMGET', K.startHook(ownerRunId), 'decision', 'until')
    return d[1] == 'accepted' and (tonumber(d[2]) or 0) > nowMs
  end
  if not S.TERMINAL_RUN[status] then return true end
  local untilMs = tonumber(retentionUntil)
  return untilMs ~= nil and untilMs > nowMs
end

-- Deletes a hook entity and its indexes, and its token when it still owns it.
function S.delete_hook(runId, hookId, token)
  redis.call('DEL', K.hook(runId, hookId))
  redis.call('ZREM', K.runHooks(runId), hookId)
  if redis.call('GET', K.hookId(hookId)) == runId then
    redis.call('DEL', K.hookId(hookId))
    redis.call('ZREM', K.hooks(), hookId)
  end
  if token then
    local tokenKey = K.hookToken(token)
    if redis.call('HGET', tokenKey, 'hookId') == hookId then
      redis.call('DEL', tokenKey)
    end
  end
end

-- Merges attribute changes ({ key, value } with value null deleting) into a
-- run's stored attributes JSON. Returns the new JSON, or nil and a refusal
-- when the merged count exceeds the limit (the count check
-- validateAttributeChanges makes with existingKeys, which only the script
-- can make atomically).
function S.merge_attributes(storedJson, changes, maxPerRun)
  local attributes = cjson.decode(storedJson or '{}')
  for _, change in ipairs(changes) do
    if S.present(change.value) then
      attributes[change.key] = change.value
    else
      attributes[change.key] = nil
    end
  end
  local count = 0
  for _ in pairs(attributes) do count = count + 1 end
  if count > maxPerRun then
    return nil, S.err('attribute-invalid',
      'Run attribute count would exceed limit ' .. maxPerRun ..
      ' (post-merge ' .. count .. ')')
  end
  if count == 0 then return '{}' end
  return cjson.encode(attributes)
end
`;
