/**
 * Hook reads. A hook is readable while its token is live (`S.token_is_live`,
 * the same test a claim uses): its run has not ended, or its retention is in
 * the future. A hook kept past its retention is skipped until a later claim
 * of its token clears it.
 *
 * ARGV[1] prefix, ARGV[2] JSON `{ op, nowMs, ... }`:
 *
 * - `get` `{ hookId }` → `{ 'ok', runId, hookFlat }` or `{ 'ok' }`
 * - `byToken` `{ token }` → `{ 'ok', runId, hookId, hookFlat }` or `{ 'ok' }`
 * - `list` `{ runId?, cursor?, limit, desc }` →
 *   `{ 'ok', hasMore, runId1, hookId1, hookFlat1, ... }` (lex order of hook
 *   ids; the cursor is the last hook id, exclusive)
 */
import { LUA_STORAGE, luaKeysFor } from './storage.js';

const HOOK_READS_BODY = `
K.init(ARGV[1])
local req = cjson.decode(ARGV[2])

-- The hook's fields when it is readable, else nil.
local function readable(runId, hookId)
  if not runId then return nil end
  local flat = redis.call('HGETALL', K.hook(runId, hookId))
  if #flat == 0 then return nil end
  local retentionUntil = nil
  for i = 1, #flat, 2 do
    if flat[i] == 'tokenRetentionUntil' then retentionUntil = flat[i + 1] end
  end
  if not S.token_is_live(runId, retentionUntil, req.nowMs) then return nil end
  return flat
end

if req.op == 'get' then
  local runId = redis.call('GET', K.hookId(req.hookId))
  local flat = readable(runId, req.hookId)
  if flat == nil then return { 'ok' } end
  return { 'ok', runId, flat }
end

if req.op == 'byToken' then
  local owner = S.hash(K.hookToken(req.token))
  if owner == nil then return { 'ok' } end
  local flat = readable(owner.runId, owner.hookId)
  if flat == nil then return { 'ok' } end
  return { 'ok', owner.runId, owner.hookId, flat }
end

-- list
local index = req.runId and K.runHooks(req.runId) or K.hooks()
local batch = math.max(req.limit + 1, 100)
local reply = { 'ok', 0 }
local found = 0
local cursor = req.cursor
while true do
  local ids
  if req.desc then
    ids = redis.call('ZREVRANGEBYLEX', index, cursor and ('(' .. cursor) or '+', '-', 'LIMIT', 0, batch)
  else
    ids = redis.call('ZRANGEBYLEX', index, cursor and ('(' .. cursor) or '-', '+', 'LIMIT', 0, batch)
  end
  for _, hookId in ipairs(ids) do
    local runId = req.runId or redis.call('GET', K.hookId(hookId))
    local flat = readable(runId, hookId)
    if flat ~= nil then
      if found == req.limit then
        reply[2] = 1
        return reply
      end
      found = found + 1
      reply[#reply + 1] = runId
      reply[#reply + 1] = hookId
      reply[#reply + 1] = flat
    end
    cursor = hookId
  end
  if #ids < batch then return reply end
end
`;

export const HOOK_READS_SOURCE = [
  luaKeysFor(LUA_STORAGE, HOOK_READS_BODY),
  LUA_STORAGE,
  HOOK_READS_BODY,
] as const;
