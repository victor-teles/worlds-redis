/**
 * Payload retention: zero retention (`$retention: '0'`),
 * `runs.deleteDataMany` and the deletion settings (`deleteDataAfterMs`,
 * and the first step of `deleteRunAfterMs`, in `lua/run-retention.ts`).
 *
 * Two steps, so that bytes become unreadable no later than they become
 * unrecoverable:
 *
 * 1. Logical expiry, in the script that decides it (the terminal event of a
 *    zero-retention run in `lua/events.ts`, a deletion request below, a
 *    deletion setting's maintenance page; `origin` `retention`, `request`
 *    or `policy`):
 *    `expiredAt` on the run (on the purge record for a candidate that was
 *    never created), the run's own payload fields and its snapshot deleted,
 *    and the run queued in `K.runPurges()`. From then on every reader treats
 *    the run's remaining copies as gone (`run_expired` in `lua/storage.ts`),
 *    and no writer stores a new one.
 * 2. Physical cleanup, in bounded pages that keep their progress in the
 *    run's purge record (`K.runPurge`), so any process may run the next page,
 *    after a restart too (`purge_page` below, run by maintenance and by a
 *    deletion request).
 *
 * Inventory of payload copies and where each goes:
 *
 * | Copy                                     | Logical expiry       | Physical cleanup          |
 * | ---------------------------------------- | -------------------- | ------------------------- |
 * | run input, output, error, context, code  | deleted at expiry    | (done)                    |
 * | snapshot (VM heap)                       | deleted at expiry    | deleted again at the end  |
 * | event payloads (`:evd`)                  | reads drop them      | key unlinked              |
 * | step input, output, error                | reads drop them      | fields deleted per step   |
 * | hook metadata (retained hooks)           | reads drop it        | field deleted per hook    |
 * | resume dedupe digest                     | (not readable)       | field deleted per record  |
 * | queue bodies: due, delayed, gated,       | never delivered,     | message deleted with its  |
 * |   pending, parked, lapsed leases         |   never written      |   indexes and gate refs   |
 * | queue body of a live delivery            | (in the handler)     | waits for its settlement  |
 * | stream chunks the run owns exclusively   | read closed, empty   | chunks unlinked, `len` 0  |
 * | stream chunks not provably its own       | (kept; flagged)      | kept, `unresolved` set    |
 *
 * Kept: every id, name, status, timestamp, attribute, stream name, event
 * meta (type, correlation id, time, World-decided fields), ordering, fence
 * counters, dedupe decisions (`created`, resume records without digest) and
 * retained hook tokens with their ownership. Operation receipts
 * (`operations.ts`) hold only digests of digests and expire within seconds.
 * Backups, replicas and bytes already delivered to a client are outside.
 */
import { LUA_KEYS } from './keys.js';
import { QUEUE_COMMON } from './queue.js';
import { LUA_STORAGE, luaKeysFor } from './storage.js';
import { STREAM_OWNERSHIP_LUA } from './streams.js';

/** Run hash fields holding user data, deleted when the run expires. */
export const RUN_PAYLOAD_FIELDS = [
  'input',
  'output',
  'error',
  'executionContext',
  'dynamicWorkflowCode',
] as const;

/** Step hash fields holding user data. */
export const STEP_PAYLOAD_FIELDS = ['input', 'output', 'error'] as const;

/**
 * Streams a zero-retention candidate may have registered before its
 * creation; one with more is refused rather than checked in pages.
 */
export const RETENTION_STREAM_LIMIT = 256;

/** Items one purge or deletion script call examines at most. */
export const PURGE_PAGE_LIMIT = 200;

/**
 * How long a purge waits before it looks again at a message still held by
 * a live delivery (its handler has the body; the purge waits for it).
 */
export const PURGE_RETRY_MS = 5_000;

const fields = (names: readonly string[]) =>
  names.map((name) => `'${name}'`).join(', ');

/**
 * `expire_run(runId, nowMs, origin)`: step 1 above, for a run that exists.
 * Needs `S` (`LUA_STORAGE`).
 */
export const LUA_EXPIRE_RUN = `
local function expire_run(runId, nowMs, origin)
  local rk = K.run(runId)
  redis.call('HSET', rk, 'expiredAt', S.num(nowMs))
  redis.call('HDEL', rk, ${fields(RUN_PAYLOAD_FIELDS)})
  redis.call('DEL', K.snapshot(runId))
  redis.call('HSET', K.runPurge(runId), 'expiredAt', S.num(nowMs), 'origin', origin)
  redis.call('ZADD', K.runPurges(), S.num(nowMs), runId)
end
`;

/**
 * `purge_page(runId, nowMs, budget)`: one bounded page of step 2. Returns
 * the items examined, the payload copies removed, whether the cleanup is
 * complete, and whether it waits for a live delivery. Needs `S`,
 * `stream_ownership` and the queue helpers (`QUEUE_COMMON`).
 *
 * Phases, in order, each from the stored `cursor`: `steps`, `hooks`,
 * `resumes` and `messages` (lex pages of their indexes), `streams` (`SSCAN`
 * of the run's stream names: a name seen twice is handled twice, which is
 * idempotent), then `events` (the event payload hash and the snapshot).
 * Every deletion is revalidated here: the run is still expired, a message
 * still belongs to the run and holds no live lease, and a stream name is
 * still the run's exclusive name (`stream_ownership`, in this script).
 */
export const LUA_PURGE_PAGE = `
-- A prefix upgraded from an older writer can have delayed, gated or
-- parked messages and resume records without a per-run index. One shared
-- cursor covers those stable keys before ANY purge can pass this phase.
-- Current writers index atomically, so later arrivals cannot be missed.
-- Escape glob metacharacters even in an operator-selected prefix.
local function inventory_page(budget)
  local key = K.purgeBackfill()
  local cursor = redis.call('GET', key)
  if cursor == 'done' then return 0, true end
  cursor = cursor or '0'
  local prefix = K.p .. ':'
  local glob = string.gsub(prefix, '([^%w:_.%-])', function(c) return string.char(92) .. c end) .. '*'
  local examined = 0
  -- Limit both matching rows and work scanning a sparse prefix.
  for i = 1, 10 do
    local page = redis.call('SCAN', cursor, 'MATCH', glob, 'COUNT', budget - examined)
    cursor = page[1]
    for _, k in ipairs(page[2]) do
      local suffix = string.sub(k, #prefix + 1)
      local id = string.match(suffix, '^q:msg:(msg_[%w_%-]+)$')
      if id then
        local m = redis.call('HMGET', k, 'runId', 'dep')
        local owner = messageRun(k, m[1], m[2])
        if present(owner) then redis.call('ZADD', K.runMessages(owner), 0, id) end
      else
        local owner, resume = string.match(suffix, '^{([^{}]+)}:resume:(.+)$')
        if owner then redis.call('ZADD', K.runResumes(owner), 0, resume) end
      end
    end
    examined = examined + #page[2]
    if cursor == '0' or examined >= budget then break end
  end
  redis.call('SET', key, cursor == '0' and 'done' or cursor)
  return cursor == '0' and examined or budget, cursor == '0'
end

local PHASES = { 'steps', 'hooks', 'inventory', 'resumes', 'messages', 'streams', 'events', 'done' }
local NEXT_PHASE = {}
for i = 1, #PHASES - 1 do NEXT_PHASE[PHASES[i]] = PHASES[i + 1] end

local function lex_page(index, cursor, count)
  return redis.call('ZRANGEBYLEX', index, cursor ~= '' and ('(' .. cursor) or '-', '+', 'LIMIT', 0, count)
end

-- 'gone' (nothing of the run's left under this id), 'deleted', or 'live'
-- (a delivery holds it: its handler has the body already; the message is
-- deleted when it settles, or once its lease lapses).
local function purge_message(runId, id)
  local mk = K.queueMessage(id)
  local m = redis.call('HMGET', mk, 'prefix', 'runId', 'state', 'gate')
  if not m[1] then return 'gone' end
  if m[2] ~= runId then return 'gone' end
  if m[3] == 'inflight' and leaseLive(id) then return 'live' end
  discardExpired(id, m[4])
  return 'deleted'
end

-- true when the name held nothing of another run's: deleted, or absent.
local function purge_stream(runId, name)
  local o = stream_ownership(name)
  if o.state == 'absent' then return true, 0 end
  if o.state ~= 'exclusive' or o.owner ~= runId then return false, 0 end
  local removed = o.length
  if removed > 0 then redis.call('UNLINK', o.chunks) end
  -- len follows the list in the same step, so the name stays exclusive;
  -- closed and pinned, nothing can be appended to it again.
  redis.call('HSET', o.meta, 'len', 0, 'done', '1', 'pinned', '1')
  redis.call('PUBLISH', K.wakeStreamChannel(name), name)
  return true, removed
end

local function purge_page(runId, nowMs, budget)
  local P = K.runPurge(runId)
  local queue = K.runPurges()
  if not run_expired(runId) then
    -- Never queued unless expired; expiry is never undone.
    redis.call('ZREM', queue, runId)
    return 0, 0, true, false
  end
  local st = redis.call('HMGET', P, 'phase', 'cursor', 'waiting', 'done')
  if st[4] == '1' then
    redis.call('ZREM', queue, runId)
    return 0, 0, true, false
  end
  local phase, cursor, waiting = st[1] or 'steps', st[2] or '', st[3] == '1'
  local examined, removed = 0, 0
  local retryAt = nil
  local function advance()
    phase, cursor, waiting = NEXT_PHASE[phase], '', false
  end
  while phase ~= 'done' and examined < budget and retryAt == nil do
    local room = budget - examined
    if phase == 'steps' or phase == 'hooks' or phase == 'resumes' then
      local index, key, names
      if phase == 'steps' then
        index, key, names = K.steps(runId), K.step, { ${fields(['input', 'output', 'error'])} }
      elseif phase == 'hooks' then
        index, key, names = K.runHooks(runId), K.hook, { 'metadata' }
      else
        index, key, names = K.runResumes(runId), K.resume, { 'digest' }
      end
      local ids = lex_page(index, cursor, room)
      for _, id in ipairs(ids) do
        removed = removed + redis.call('HDEL', key(runId, id), unpack(names))
        cursor = id
      end
      examined = examined + #ids
      if #ids < room then advance() end
    elseif phase == 'inventory' then
      local n, done = inventory_page(room)
      examined = examined + n
      if done then advance() end
    elseif phase == 'messages' then
      local ids = lex_page(K.runMessages(runId), cursor, room)
      for _, id in ipairs(ids) do
        local outcome = purge_message(runId, id)
        if outcome == 'live' then
          waiting = true
        else
          redis.call('ZREM', K.runMessages(runId), id)
          if outcome == 'deleted' then removed = removed + 1 end
        end
        cursor = id
      end
      examined = examined + #ids
      if #ids < room then
        if waiting then
          -- Another pass once the delivery settled or its lease lapsed.
          cursor, waiting = '', false
          retryAt = nowMs + ${PURGE_RETRY_MS}
        else
          advance()
        end
      end
    elseif phase == 'streams' then
      local reply = redis.call('SSCAN', K.runStreams(runId), cursor ~= '' and cursor or '0', 'COUNT', room)
      for _, name in ipairs(reply[2]) do
        local owned, n = purge_stream(runId, name)
        if not owned then redis.call('HSET', P, 'unresolved', '1') end
        removed = removed + n
      end
      examined = examined + math.max(1, #reply[2])
      cursor = reply[1]
      if cursor == '0' then advance() end
    else -- events
      removed = removed + redis.call('UNLINK', K.eventData(runId))
      redis.call('DEL', K.snapshot(runId))
      examined = examined + 1
      advance()
    end
  end
  if phase == 'done' then
    redis.call('HSET', P, 'done', '1', 'doneAt', S.num(nowMs))
    redis.call('HDEL', P, 'phase', 'cursor', 'waiting')
    redis.call('ZREM', queue, runId)
    return examined, removed, true, false
  end
  redis.call('HSET', P, 'phase', phase, 'cursor', cursor, 'waiting', waiting and '1' or '0')
  redis.call('ZADD', queue, S.num(retryAt or nowMs), runId)
  return examined, removed, false, retryAt ~= nil
end
`;

/**
 * `preflight_streams(runId, budget)`: before a run that has not expired is
 * expired, every stream name registered under it must be absent or
 * exclusively its own. Each such name is pinned as it is checked, so no
 * other run id can write to it, and names are only ever added to a run's
 * set: a preflight that spans calls restarts when the set's size changed
 * since it began. Returns `'done'`, `'more'` (progress stored in the purge
 * record) or `'ambiguous'` and the first name that is not provably the
 * run's; then the names examined. The caller expires the run in the same
 * script as a `'done'`. Shared by `runs.deleteDataMany` and the deletion
 * settings (`lua/run-retention.ts`). Needs `stream_ownership`.
 */
export const LUA_PREFLIGHT_STREAMS = `
local function preflight_streams(runId, budget)
  local P = K.runPurge(runId)
  local registered = K.runStreams(runId)
  local size = redis.call('SCARD', registered)
  local pre = redis.call('HMGET', P, 'preCursor', 'preSize')
  local cursor = pre[1] or '0'
  if pre[2] and tonumber(pre[2]) ~= size then cursor = '0' end
  local examined = 0
  repeat
    local reply = redis.call('SSCAN', registered, cursor, 'COUNT', math.max(1, budget - examined))
    for _, name in ipairs(reply[2]) do
      local o = stream_ownership(name)
      if o.state == 'exclusive' and o.owner == runId then
        if not o.pinned then redis.call('HSET', o.meta, 'pinned', '1') end
      elseif o.state ~= 'absent' then
        redis.call('HDEL', P, 'preCursor', 'preSize')
        return 'ambiguous', name, examined + #reply[2]
      end
    end
    examined = examined + math.max(1, #reply[2])
    cursor = reply[1]
  until cursor == '0' or examined >= budget
  if cursor ~= '0' then
    redis.call('HSET', P, 'preCursor', cursor, 'preSize', size)
    return 'more', nil, examined
  end
  redis.call('HDEL', P, 'preCursor', 'preSize')
  return 'done', nil, examined
end
`;

export const PURGE_PARTS = [
  LUA_STORAGE,
  QUEUE_COMMON,
  STREAM_OWNERSHIP_LUA,
  LUA_EXPIRE_RUN,
  LUA_PURGE_PAGE,
];

/*
 * Maintenance task `purge`: ARGV[1] prefix, ARGV[2] the World clock (ms),
 * ARGV[3] the page's item budget. Continues the cleanups due in
 * K.runPurges(), earliest first. Replies `{ 'ok', examined, removed, more }`.
 */
const PURGE_MAINTENANCE_BODY = `
K.init(ARGV[1])
local now, budget = tonumber(ARGV[2]), tonumber(ARGV[3])
local queue = K.runPurges()
local examined, removed = 0, 0
while examined < budget do
  local runId = redis.call('ZRANGEBYSCORE', queue, '-inf', S.num(now), 'LIMIT', 0, 1)[1]
  if runId == nil then break end
  local n, r, done, waiting = purge_page(runId, now, budget - examined)
  -- A run with nothing left still costs a visit.
  examined, removed = examined + math.max(n, 1), removed + r
  if not done and not waiting then break end
end
local more = #redis.call('ZRANGEBYSCORE', queue, '-inf', S.num(now), 'LIMIT', 0, 1) > 0
return { 'ok', examined, removed, more and 1 or 0 }
`;

export const PURGE_MAINTENANCE_SOURCE = [
  LUA_KEYS,
  ...PURGE_PARTS,
  PURGE_MAINTENANCE_BODY,
] as const;

/*
 * One bounded step of deleting one run's data (`runs.deleteDataMany`).
 * ARGV[1] prefix, ARGV[2] run id, ARGV[3] the World clock (ms), ARGV[4]
 * the item budget. Replies `{ 'ok', state, detail }`:
 *
 * - `deleted` / `already_deleted` / `not_created`: complete.
 *   `deleted` is answered once, to the first request that sees the
 *   cleanup of a deletion it requested complete.
 * - `skipped` with the run's status: not finished (a candidate admitted
 *   without its run reads as `pending`).
 * - `not_found`.
 * - `unresolved`: complete, but a stream name registered under the run is
 *   not provably its own; its bytes are kept.
 * - `ambiguous`: refused before anything changed, for the same reason,
 *   found by the preflight.
 * - `more`: work remains (preflight or cleanup); its progress is stored.
 *
 * Preflight: a run that has not expired is deleted only if every stream
 * name registered under it is absent or exclusively its own. Each such name
 * is pinned as it is checked, so no other run id can write to it, and
 * names are only ever added to a run's set: a preflight that spans calls
 * restarts when the set's size changed since it began, and the call that
 * finishes it also expires the run, in the same script.
 */
const DELETE_DATA_BODY = `
K.init(ARGV[1])
local runId, now, budget = ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
local P = K.runPurge(runId)

local function cleanup(complete)
  -- A cleanup that kept a name it could not prove the run's own is looked
  -- at again on request: once the operator removed that name (or it reads
  -- as the run's own), this pass finishes the deletion. Only the streams
  -- and events phases run again, and both are idempotent.
  -- recheck marks a second look that maintenance finished after this
  -- request ran out of calls: its result is answered once, not looked at
  -- a third time, so a run with many names still gets its final answer.
  local kept = redis.call('HMGET', P, 'done', 'unresolved', 'recheck')
  if kept[1] == '1' and kept[2] == '1' then
    if kept[3] == '1' then
      redis.call('HDEL', P, 'recheck')
      return { 'ok', 'unresolved' }
    end
    redis.call('HDEL', P, 'done', 'doneAt', 'unresolved', 'waiting')
    redis.call('HSET', P, 'phase', 'streams', 'cursor', '', 'recheck', '1')
  end
  local n, _, done = purge_page(runId, now, budget)
  if not done then return { 'ok', 'more' } end
  redis.call('HDEL', P, 'recheck')
  if redis.call('HGET', P, 'unresolved') == '1' then return { 'ok', 'unresolved' } end
  return { 'ok', complete() }
end

local r = redis.call('HMGET', K.run(runId), 'status', 'expiredAt')
if not r[1] then
  -- Deleted whole (lua/run-retention.ts): its purge record is a fence.
  if S.run_deleted(runId) then return { 'ok', 'not_found' } end
  if redis.call('HEXISTS', P, 'expiredAt') == 1 then
    return cleanup(function() return 'not_created' end)
  end
  local decision = redis.call('HGET', K.startHook(runId), 'decision')
  if decision == 'accepted' then return { 'ok', 'skipped', 'pending' } end
  if decision ~= 'fenced' and decision ~= 'rejected' then return { 'ok', 'not_found' } end
  -- Never created, and never will be: what it held before its creation
  -- (streams, its start message) goes.
  redis.call('HSET', P, 'expiredAt', S.num(now), 'origin', 'request')
  redis.call('ZADD', K.runPurges(), S.num(now), runId)
  return cleanup(function() return 'not_created' end)
end
if not S.TERMINAL_RUN[r[1]] then return { 'ok', 'skipped', r[1] } end

local function finished()
  local p = redis.call('HMGET', P, 'origin', 'reported')
  if p[1] == 'request' and p[2] ~= '1' then
    redis.call('HSET', P, 'reported', '1')
    return 'deleted'
  end
  return 'already_deleted'
end
if r[2] then return cleanup(finished) end

-- Preflight, then expiry, then cleanup.
local state, name = preflight_streams(runId, budget)
if state == 'ambiguous' then return { 'ok', 'ambiguous', name } end
if state == 'more' then return { 'ok', 'more' } end
expire_run(runId, now, 'request')
return cleanup(finished)
`;

export const DELETE_DATA_SOURCE = [
  LUA_KEYS,
  ...PURGE_PARTS,
  LUA_PREFLIGHT_STREAMS,
  DELETE_DATA_BODY,
] as const;

/*
 * Read-only inventory of one page of runs, for `scripts/prune.mjs`.
 * ARGV[1] prefix, ARGV[2] cursor (exclusive run id, '' from the start),
 * ARGV[3] limit. Replies `{ 'ok', nextCursor | '', { runId, status,
 * completedAt, expiredAt, retention, retentionAttr, purge }... }` where
 * `purge` is '' (none), `pending`, `done` or `unresolved`, and
 * `retentionAttr` is the stored `$retention` attribute ('' when absent).
 */
const INVENTORY_BODY = `
K.init(ARGV[1])
local cursor, limit = ARGV[2], tonumber(ARGV[3])
local ids = redis.call('ZRANGEBYLEX', K.runs(), cursor ~= '' and ('(' .. cursor) or '-', '+', 'LIMIT', 0, limit)
local reply = { 'ok', #ids == limit and ids[#ids] or '' }
for _, runId in ipairs(ids) do
  local r = redis.call('HMGET', K.run(runId), 'status', 'completedAt', 'expiredAt', 'retention', 'attributes')
  local attr = ''
  local ok, attributes = pcall(cjson.decode, r[5] or '{}')
  if ok and type(attributes) == 'table' and type(attributes['$retention']) == 'string' then
    attr = attributes['$retention']
  end
  local p = redis.call('HMGET', K.runPurge(runId), 'expiredAt', 'done', 'unresolved')
  local purge = ''
  if p[1] then
    if p[3] == '1' then purge = 'unresolved' elseif p[2] == '1' then purge = 'done' else purge = 'pending' end
  end
  reply[#reply + 1] = { runId, r[1] or '', r[2] or '', r[3] or '', r[4] or '', attr, purge }
end
return reply
`;

export const INVENTORY_SOURCE = [
  luaKeysFor(INVENTORY_BODY),
  INVENTORY_BODY,
] as const;
