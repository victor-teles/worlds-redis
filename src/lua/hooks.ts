/**
 * Hook reads and hook maintenance.
 *
 * A hook is readable while its token is live (`S.token_is_live`, the same
 * test a claim uses): its run has not ended, or its retention is in the
 * future. A hook that is not live is unreadable and its token claimable at
 * once; deleting it is bookkeeping, done by the next claim of its token or
 * by maintenance, in bounded pages.
 *
 * Every script here examines a bounded number of ids per call, so none of
 * them holds Redis for long whatever the indexes hold.
 */
import { LUA_STORAGE, luaKeysFor } from './storage.js';

/** Hook ids one list call examines at most (visible or not). */
export const HOOK_LIST_SCAN_LIMIT = 500;
/** Waits and hooks a run's finish releases itself; maintenance does the rest. */
export const RUN_FINISH_RELEASE_LIMIT = 100;
/** Items one maintenance call examines at most. */
export const MAINTENANCE_PAGE_LIMIT = 200;

/**
 * Releases a finished run's waits and hooks. Callers check the run has
 * finished. Defines `release_hook` and `release_run_page`.
 */
export const LUA_RUN_RELEASE = `
-- One hook of a finished run: while its token is retained it stays,
-- indexed by its retention end in K.hookExpiry(); otherwise it is deleted.
-- Returns 1 when deleted.
local function release_hook(runId, hookId, nowMs)
  local h = redis.call('HMGET', K.hook(runId, hookId), 'token', 'tokenRetentionUntil')
  local untilMs = tonumber(h[2])
  if h[1] and untilMs ~= nil and untilMs > nowMs then
    redis.call('ZADD', K.hookExpiry(), S.num(untilMs), S.expiry_member(runId, hookId))
    return 0
  end
  S.delete_hook(runId, hookId, h[1] or nil)
  return 1
end

-- One page (at most \`budget\` items) of a finished run's release: its open
-- waits, then its hooks in id order after the stored cursor (an exclusive
-- lex bound, so deleting the hooks already passed skips none). Returns the
-- items examined, the items deleted, and whether the release is complete.
local function release_run_page(runId, nowMs, budget)
  local waits = K.waits(runId)
  local waitIds = redis.call('SPOP', waits, budget)
  for _, waitId in ipairs(waitIds) do redis.call('DEL', K.wait(runId, waitId)) end
  local examined, removed = #waitIds, #waitIds
  local room = budget - examined
  local state = K.runCleanup(runId)
  local after = redis.call('HGET', state, 'hook')
  -- One id more than the page takes tells whether any follow.
  local hookIds = redis.call('ZRANGEBYLEX', K.runHooks(runId),
    after and ('(' .. after) or '-', '+', 'LIMIT', 0, room + 1)
  local done = #hookIds <= room and redis.call('EXISTS', waits) == 0
  for i = 1, math.min(#hookIds, room) do
    removed = removed + release_hook(runId, hookIds[i], nowMs)
    after = hookIds[i]
  end
  examined = examined + math.min(#hookIds, room)
  if done then
    redis.call('DEL', state)
  elseif after then
    redis.call('HSET', state, 'hook', after)
  end
  return examined, removed, done
end
`;

/*
 * ARGV[1] prefix, ARGV[2] JSON `{ op, nowMs, ... }`:
 *
 * - `get` `{ hookId }` → `{ 'ok', runId, hookFlat }` or `{ 'ok' }`
 * - `byToken` `{ token }` → `{ 'ok', runId, hookId, hookFlat }` or `{ 'ok' }`
 * - `list` `{ runId?, cursor?, limit, desc }` →
 *   `{ 'ok', hasMore, continuation, examined, runId1, hookId1, hookFlat1, ... }`
 *   in lex order of hook ids. The cursor is a hook id, exclusive. At most
 *   HOOK_LIST_SCAN_LIMIT ids are examined: when they run out first, the
 *   page is short (possibly empty) with `hasMore`, and `continuation` is
 *   the last id examined, every id up to it returned or unreadable. A
 *   readable id past a full page is not consumed: `continuation` stops
 *   before it.
 */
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
  -- A retained hook of an expired run keeps its token, not its metadata.
  if S.run_expired(runId) then
    local kept = {}
    for i = 1, #flat, 2 do
      if flat[i] ~= 'metadata' then
        kept[#kept + 1] = flat[i]
        kept[#kept + 1] = flat[i + 1]
      end
    end
    flat = kept
  end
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
  if redis.call('HGET', K.hook(owner.runId, owner.hookId), 'token') ~= req.token then return { 'ok' } end
  local flat = readable(owner.runId, owner.hookId)
  if flat == nil then return { 'ok' } end
  return { 'ok', owner.runId, owner.hookId, flat }
end

-- list
local index = req.runId and K.runHooks(req.runId) or K.hooks()
local scanLimit = ${HOOK_LIST_SCAN_LIMIT}
local reply = { 'ok', 0, '', 0 }
local found, examined = 0, 0
local cursor = req.cursor
local function page(hasMore)
  reply[2] = hasMore and 1 or 0
  reply[3] = cursor or ''
  reply[4] = examined
  return reply
end
while true do
  -- One id past what this call may still examine, to tell whether more
  -- follow without examining it.
  local count = math.min(scanLimit - examined, math.max(req.limit - found + 1, 100)) + 1
  local ids
  if req.desc then
    ids = redis.call('ZREVRANGEBYLEX', index, cursor and ('(' .. cursor) or '+', '-', 'LIMIT', 0, count)
  else
    ids = redis.call('ZRANGEBYLEX', index, cursor and ('(' .. cursor) or '-', '+', 'LIMIT', 0, count)
  end
  for _, hookId in ipairs(ids) do
    if examined == scanLimit then return page(true) end
    examined = examined + 1
    local runId = req.runId or redis.call('GET', K.hookId(hookId))
    local flat = readable(runId, hookId)
    if flat ~= nil then
      if found == req.limit then return page(true) end
      found = found + 1
      reply[#reply + 1] = runId
      reply[#reply + 1] = hookId
      reply[#reply + 1] = flat
    end
    cursor = hookId
  end
  if #ids < count then return page(false) end
end
`;

export const HOOK_READS_SOURCE = [
  luaKeysFor(LUA_STORAGE, HOOK_READS_BODY),
  LUA_STORAGE,
  HOOK_READS_BODY,
] as const;

/*
 * One bounded maintenance page. ARGV[1] prefix, ARGV[2] task, ARGV[3] the
 * World clock (ms), ARGV[4] the page's item budget, ARGV[5] how long a
 * finished backfill pass rests (ms). Replies `{ 'ok', examined, removed,
 * more }`. Every decision is revalidated here, in the page that acts on it.
 *
 * - `cleanup`: continues the releases finished runs queued in
 *   K.runCleanups(), oldest first, from each run's stored cursor.
 * - `expire`: deletes the retained hooks whose retention ended, in
 *   K.hookExpiry() order. An entry whose run is not finished is dropped:
 *   that run's own release reconsiders the hook when it finishes.
 * - `backfill`: walks K.hooks() from a stored cursor and releases the hooks
 *   of finished runs that no index covers (written before these indexes
 *   existed, or by an older process during a rolling upgrade). A pass that
 *   saw hooks rests for ARGV[5], then starts over.
 */
const HOOK_MAINTENANCE_BODY = `
K.init(ARGV[1])
local task, now, budget = ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
local examined, removed, more = 0, 0, false

local function finished(runId)
  local status = redis.call('HGET', K.run(runId), 'status')
  return status and S.TERMINAL_RUN[status] or false
end

if task == 'cleanup' then
  local queue = K.runCleanups()
  while examined < budget do
    local runId = redis.call('ZRANGE', queue, 0, 0)[1]
    if runId == nil then break end
    if not finished(runId) then
      -- Only a finished run is queued; one deleted whole has nothing left
      -- (lua/run-retention.ts releases before it deletes).
      redis.call('ZREM', queue, runId)
      redis.call('DEL', K.runCleanup(runId))
      examined = examined + 1
    else
      local n, r, done = release_run_page(runId, now, budget - examined)
      examined, removed = examined + n, removed + r
      if not done then break end
      redis.call('ZREM', queue, runId)
      -- A run with nothing left still costs a visit.
      if n == 0 then examined = examined + 1 end
    end
  end
  more = redis.call('EXISTS', queue) == 1
elseif task == 'expire' then
  local index = K.hookExpiry()
  local due = redis.call('ZRANGEBYSCORE', index, '-inf', S.num(now), 'LIMIT', 0, budget)
  for _, member in ipairs(due) do
    examined = examined + 1
    local pair = cjson.decode(member)
    if finished(pair[1]) then
      removed = removed + release_hook(pair[1], pair[2], now)
    else
      redis.call('ZREM', index, member)
    end
  end
  more = #due == budget
elseif task == 'backfill' then
  local state = K.hookBackfill()
  local b = redis.call('HMGET', state, 'cursor', 'next')
  local after = b[1]
  if after or (tonumber(b[2]) or 0) <= now then
    local ids = redis.call('ZRANGEBYLEX', K.hooks(), after and ('(' .. after) or '-', '+', 'LIMIT', 0, budget)
    for _, hookId in ipairs(ids) do
      examined = examined + 1
      local runId = redis.call('GET', K.hookId(hookId))
      if not runId then
        -- A listed id no lookup can read.
        redis.call('ZREM', K.hooks(), hookId)
        removed = removed + 1
      elseif finished(runId) then
        removed = removed + release_hook(runId, hookId, now)
      end
    end
    if #ids == budget then
      redis.call('HSET', state, 'cursor', ids[#ids])
      more = true
    elseif after or #ids > 0 then
      redis.call('HDEL', state, 'cursor')
      redis.call('HSET', state, 'next', S.num(now + tonumber(ARGV[5])))
    end
  end
else
  return S.err('bad-request', 'Unknown maintenance task "' .. tostring(task) .. '"')
end
return { 'ok', examined, removed, more and 1 or 0 }
`;

export const HOOK_MAINTENANCE_SOURCE = [
  luaKeysFor(LUA_STORAGE, LUA_RUN_RELEASE, HOOK_MAINTENANCE_BODY),
  LUA_STORAGE,
  LUA_RUN_RELEASE,
  HOOK_MAINTENANCE_BODY,
] as const;
