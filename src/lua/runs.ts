/**
 * Run scripts besides `events.create`.
 *
 * `RUNS_LIST`: ARGV[1] prefix, ARGV[2] JSON `{ statuses?, workflowName?,
 * cursor?, limit, desc, fields? }`. Reads one run index per status (the
 * name and status index when both filter), or the name index, or every
 * run, each from the cursor in run id order (run ids are ULIDs, so that is
 * creation order), at most `limit + 1` ids from each, and merges them: the
 * work is bounded by the page, never by the runs the filter skips. Returns
 * `{ 'ok', hasMore, runId1, runFlat1, ... }`, read in one snapshot; with
 * `fields`, each run's flat holds only those fields (`HMGET`).
 *
 * `SET_ATTRIBUTES` (`runs.experimentalSetAttributes`): ARGV[1] prefix,
 * ARGV[2] JSON `{ runId, changes, attrMax, nowMs }` → `{ 'ok',
 * attributesJson }`.
 */
import { LUA_STORAGE, luaKeysFor } from './storage.js';

const RUNS_LIST_BODY = `
K.init(ARGV[1])
local req = cjson.decode(ARGV[2])
local indexes = {}
if req.statuses then
  for i, status in ipairs(req.statuses) do
    if req.workflowName then
      indexes[i] = K.runsByNameStatus(req.workflowName, status)
    else
      indexes[i] = K.runsByStatus(status)
    end
  end
elseif req.workflowName then
  indexes[1] = K.runsByName(req.workflowName)
else
  indexes[1] = K.runs()
end
local want = req.limit + 1
local cursor = req.cursor

local function range(index)
  if req.desc then
    return redis.call('ZREVRANGEBYLEX', index, cursor and ('(' .. cursor) or '+', '-', 'LIMIT', 0, want)
  end
  return redis.call('ZRANGEBYLEX', index, cursor and ('(' .. cursor) or '-', '+', 'LIMIT', 0, want)
end

-- Byte order, as the lex indexes sort (Lua's < follows the locale).
local function before(a, b)
  local n = math.min(#a, #b)
  for i = 1, n do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then return x < y end
  end
  return #a < #b
end

local ids
if #indexes == 1 then
  ids = range(indexes[1])
else
  -- A k-way merge of sorted lists; a run id sits in one status index at a
  -- time, and one seen twice is taken once.
  local lists, pos = {}, {}
  for i, index in ipairs(indexes) do lists[i] = range(index); pos[i] = 1 end
  ids = {}
  local seen = {}
  while #ids < want do
    local best, bestId = nil, nil
    for i = 1, #lists do
      local id = lists[i][pos[i]]
      if id ~= nil and (bestId == nil or (req.desc and before(bestId, id)) or (not req.desc and before(id, bestId))) then
        best, bestId = i, id
      end
    end
    if best == nil then break end
    pos[best] = pos[best] + 1
    if not seen[bestId] then
      seen[bestId] = true
      ids[#ids + 1] = bestId
    end
  end
end

local reply = { 'ok', #ids > req.limit and 1 or 0 }
local fields = req.fields
for i = 1, math.min(#ids, req.limit) do
  local runId = ids[i]
  local key = K.run(runId)
  reply[#reply + 1] = runId
  if fields then
    local values = redis.call('HMGET', key, unpack(fields))
    local flat = {}
    for j, name in ipairs(fields) do
      if values[j] then flat[#flat + 1] = name; flat[#flat + 1] = values[j] end
    end
    reply[#reply + 1] = flat
  else
    reply[#reply + 1] = redis.call('HGETALL', key)
  end
end
return reply
`;

const SET_ATTRIBUTES_BODY = `
K.init(ARGV[1])
local req = cjson.decode(ARGV[2])
local key = K.run(req.runId)
local r = redis.call('HMGET', key, 'attributes', 'retention')
local stored = r[1]
if not stored then
  return S.err('run-not-found', 'Workflow run "' .. req.runId .. '" not found', { runId = req.runId })
end
local merged, refusal = S.merge_attributes(stored, req.changes, req.attrMax)
if refusal then return refusal end
refusal = S.retention_refusal(r[2] or nil, req.changes, merged)
if refusal then return refusal end
redis.call('HSET', key, 'attributes', merged, 'updatedAt', S.num(req.nowMs))
return { 'ok', merged }
`;

export const RUNS_LIST_SOURCE = [
  luaKeysFor(RUNS_LIST_BODY),
  RUNS_LIST_BODY,
] as const;
export const SET_ATTRIBUTES_SOURCE = [
  luaKeysFor(LUA_STORAGE, SET_ATTRIBUTES_BODY),
  LUA_STORAGE,
  SET_ATTRIBUTES_BODY,
] as const;
