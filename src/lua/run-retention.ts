/**
 * The deletion settings (`retention` in `config.ts`): maintenance tasks
 * that delete finished runs a set time after they finished. Every decision
 * is made, and remade, here, in the script that deletes, from the run's
 * stored `status` and `completedAt` against the World clock of the calling
 * process (`ARGV[3]`, as hook retention judges `tokenRetentionUntil`).
 *
 * A run is due under a setting of `afterMs` once its status is terminal
 * and `completedAt + afterMs <= now`. A run that is not terminal, or whose
 * `completedAt` is absent or not decimal digits, is never touched.
 *
 * Finding due runs (no scan of runs, no scan of keys):
 *
 * - `K.runsFinished()`: every finish indexes its run here, scored by its
 *   `completedAt`, from the first maintenance call of any process with a
 *   setting on (`K.retentionOn()`, read by the finish in `lua/events.ts`).
 *   Whatever the finishing process's own settings.
 * - `K.runsKept()`: runs whose payloads are gone and whose records stay.
 *   Task `data` moves each run from the first index to this one once, so
 *   with `deleteDataAfterMs` alone no kept run is looked at twice.
 * - `K.runsDeferred()`: runs a setting looks at again later, scored by
 *   when: a stream not provably the run's (an hour), a retained hook (its
 *   retention end), a live delivery (the purge's retry). Back into their
 *   index when due.
 * - `K.runsDeleting()`: runs whose full deletion passed its point of no
 *   return (below); finished first, by any process with `deleteRunAfterMs`.
 * - Task `backfill`: runs finished before any process had a setting on, or
 *   by an earlier version, are in no index. A resumable pass over the
 *   terminal status indexes (`K.finishedBackfill()`) indexes them; each
 *   complete pass rests for a day.
 *
 * Task `data` (`deleteDataAfterMs`): what `runs.deleteDataMany` does, by
 * the same code (`lua/retention.ts`): the stream preflight, logical expiry
 * (`origin` `policy`), then the purge, which maintenance's `purge` task
 * continues. A run the preflight refuses (a stream not provably its own)
 * keeps its data and is looked at again after `RETENTION_RECHECK_MS`.
 *
 * Task `runs` (`deleteRunAfterMs`), in order, each phase resumable:
 *
 * 1. Payloads, as task `data`, then the purge's pages until complete. A
 *    purge waiting on a live delivery, or one that kept a stream it cannot
 *    prove the run's, defers the run (the latter is looked at again, as a
 *    deletion request does, once per visit).
 * 2. Waits and hooks, released as at the finish (`release_run_page`). A
 *    hook whose token is still retained keeps the whole run until its
 *    `tokenRetentionUntil`: the token keeps excluding other claimants.
 * 3. Streams: each name the run exclusively owns is unlinked (its bytes
 *    went in step 1). A name that still names the run but is not provably
 *    its own keeps the whole run, looked at again in an hour.
 * 4. The seal, one script: the run's record and every index that lists it
 *    go, and its purge record gets `deletedAt`. From here the run reads as
 *    one that never existed, and its purge record is the fence that keeps
 *    its id from being created or written again (`S.run_deleted`,
 *    `run_expired`).
 * 5. The rest of its keys, in pages (`dphase`): correlation lists, waits,
 *    tombstones and hooks by the correlation ids its log names (the log's
 *    slots are dense from 1 to the run's `seq`, kept as `dseq` at the
 *    seal), then steps, resumes, and the remaining sets; the purge record
 *    is cut down to `expiredAt` and `deletedAt` and given a lifetime of
 *    `DELETED_RUN_FENCE_MS`. Redis removes it then, and nothing of the run
 *    is left: its id reads, and is written, as one never used.
 *
 * Each page examines at most its budget of items, except where Redis
 * returns a small set whole (`SSCAN` of a run's stream names, as in the
 * purge).
 *
 * Inventory (`keys.ts`), for a deleted run:
 *
 * | Key                                      | Goes                                              |
 * | ---------------------------------------- | ------------------------------------------------- |
 * | `{run}:run`                              | at the seal                                       |
 * | `{run}:ev`                               | step 5, after its correlation ids are read        |
 * | `{run}:evd`                              | the purge (step 1); again in step 5               |
 * | `{run}:corr:<id>`                        | step 5, by the correlation ids in `ev`            |
 * | `{run}:created`                          | step 5                                            |
 * | `{run}:step:<id>`, `{run}:steps`         | step 5 (index, and by correlation id)             |
 * | `{run}:wait:<id>`, `{run}:waits`         | open: step 2; completed: step 5 by correlation id |
 * | `{run}:hook:<id>`, `{run}:hooks`         | step 2 (`S.delete_hook`); retained: run deferred  |
 * | `{run}:resume:<id>`, `{run}:resumes`     | step 5 (index; `purge-backfill` indexed old ones) |
 * | `{run}:claimed:<hookId>`                 | step 5, by hook ids in `ev` and the start hook id |
 * | `{run}:snapshot`                         | the purge; again at the seal                      |
 * | `{run}:streams`                          | step 5 (its names in step 3)                      |
 * | `{run}:orch`, `{run}:cleanup`            | at the seal                                       |
 * | `{run}:msgs`                             | emptied by the purge; deleted in step 5           |
 * | `{run}:purge`                            | the fence (`expiredAt`, `deletedAt`): expires     |
 * |                                          |   `DELETED_RUN_FENCE_MS` after the deletion       |
 * | `runs`, `runs:s:*`, `runs:n:*`, `runs:ns:*` | at the seal                                    |
 * | `hooks`, `hook-id:*`, `hook-token:*`     | with each hook, only while they name it; the     |
 * |                                          |   start hook's id and token at the seal           |
 * | `hook-expiry` entries                    | with each hook                                    |
 * | `start-hook:<run>`                       | at the seal                                       |
 * | `run-cleanup`, `run-purge` entries       | at the seal (both are done by then)               |
 * | `run-finished`, `run-kept`, `run-deferred` | at the seal; `run-deleting` at the end          |
 * | `stream:{name}:meta`, `:chunks`          | step 3 for names it owns; others untouched        |
 * | `q:msg:*` and every queue index entry    | the purge (a live lease is waited for)            |
 * | `q:gate:<gate>`, its `:waiting`, `q:drains` | with the owner message; again at the seal    |
 * | `receipt:*`                              | digests only; expire within seconds               |
 * | `rate:*`, `q:hold:*`, `q:repair`, `q:recovery`, | not per run; unchanged                     |
 * |   `queue-auth-key`, backfill cursors     |                                                   |
 *
 * Other runs' own records may still name a deleted run: a hook's victim
 * keeps its `claimed` tombstone and `hook_disposed` event naming the run
 * that force-claimed it, and payloads can hold run ids. Those stay; what
 * follows them answers not found.
 */
import { TERMINAL_WORKFLOW_RUN_STATUSES } from '@workflow/world';
import { LUA_RUN_RELEASE } from './hooks.js';
import { LUA_KEYS } from './keys.js';
import {
  LUA_PREFLIGHT_STREAMS,
  PURGE_PARTS,
  PURGE_RETRY_MS,
} from './retention.js';
import { luaLiteral } from './storage.js';

/**
 * How long a run that a setting could not delete, because a stream it
 * names is not provably its own, waits before maintenance looks again.
 */
export const RETENTION_RECHECK_MS = 60 * 60 * 1000;

/**
 * How long a deleted run's fence outlives it, as a Redis key lifetime: the
 * time in which a writer that still holds the id (a step that outlived its
 * run, a redelivered message, a retried start) is refused instead of
 * writing keys nothing would delete. As long as the longest hook token
 * retention. Without an end, every run ever deleted would keep a key.
 */
export const DELETED_RUN_FENCE_MS = 30 * 24 * 60 * 60 * 1000;

/*
 * ARGV[1] prefix, ARGV[2] task (`data`, `runs` or `backfill`), ARGV[3] the
 * World clock (ms), ARGV[4] the page's item budget, ARGV[5] the setting
 * (ms; unused by `backfill`), ARGV[6] how long a complete backfill pass
 * rests (ms), ARGV[7..] queue prefixes whose run gates a seal deletes.
 * Replies `{ 'ok', examined, removed, more, unresolved }`: `removed` counts
 * runs whose payloads expired (`data`) or that were deleted (`runs`);
 * `unresolved`, runs kept for a stream not provably their own.
 */
const RUN_RETENTION_BODY = `
K.init(ARGV[1])
local task, now, budget = ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
local afterMs, restMs = tonumber(ARGV[5]), tonumber(ARGV[6])
local FINISHED, KEPT = K.runsFinished(), K.runsKept()
local DEFERRED, DELETING = K.runsDeferred(), K.runsDeleting()
local examined, removed, unresolved, more = 0, 0, 0, false

-- From now on every finish indexes its run (lua/events.ts).
if redis.call('EXISTS', K.retentionOn()) == 0 then redis.call('SET', K.retentionOn(), '1') end

-- The stored finish of a run, or nil: not terminal, or no valid completedAt.
local function finished_at(status, completedAt)
  if not status or not S.TERMINAL_RUN[status] then return nil end
  if not completedAt or #completedAt > 15 or not string.match(completedAt, '^%d+$') then return nil end
  return tonumber(completedAt)
end

local function defer(runId, at)
  redis.call('ZREM', FINISHED, runId)
  redis.call('ZREM', KEPT, runId)
  redis.call('ZADD', DEFERRED, S.num(at), runId)
end

-- Deferred runs whose time came go back to the index they wait in.
local function requeue()
  local due = redis.call('ZRANGEBYSCORE', DEFERRED, '-inf', S.num(now), 'LIMIT', 0, budget)
  for _, runId in ipairs(due) do
    examined = examined + 1
    redis.call('ZREM', DEFERRED, runId)
    local r = redis.call('HMGET', K.run(runId), 'status', 'completedAt')
    local at = finished_at(r[1], r[2])
    if at then redis.call('ZADD', S.run_expired(runId) and KEPT or FINISHED, S.num(at), runId) end
  end
end

-- The earliest entry of an index that is due under this setting, and its score.
local function first_due(index)
  local e = redis.call('ZRANGEBYSCORE', index, '-inf', S.num(now - afterMs), 'WITHSCORES', 'LIMIT', 0, 1)
  return e[1], tonumber(e[2])
end

local function any_due(index)
  return #redis.call('ZRANGEBYSCORE', index, '-inf', S.num(now), 'LIMIT', 0, 1) > 0
end

-- nil when the run may proceed; else the outcome for a run the setting
-- must not touch (dropped from its index) or that is not due yet by its
-- stored finish (re-scored).
local function not_due(runId, index, r)
  local at = finished_at(r[1], r[2])
  if not at then
    -- Not a finished run with a known finish: never deleted by a setting.
    -- One still running is indexed again by its finish.
    redis.call('ZREM', index, runId)
    return 'skipped'
  end
  if at + afterMs > now then
    redis.call('ZADD', index, S.num(at), runId)
    return 'later'
  end
  return nil
end

-- Its payloads, as runs.deleteDataMany expires them. 'done', 'more' or
-- 'ambiguous', and the names examined.
local function expire_payloads(runId, room)
  if S.run_expired(runId) then return 'done', 0 end
  local state, _, n = preflight_streams(runId, room)
  if state == 'done' then expire_run(runId, now, 'policy') end
  return state, n
end

if task == 'data' then
  requeue()
  while examined < budget do
    local runId = first_due(FINISHED)
    if not runId then break end
    examined = examined + 1
    local r = redis.call('HMGET', K.run(runId), 'status', 'completedAt')
    local skip = not_due(runId, FINISHED, r)
    -- Its streams need room of their own: the next page takes it.
    if not skip and examined >= budget then break end
    if not skip then
      local expired = S.run_expired(runId)
      local state, n = expire_payloads(runId, budget - examined)
      examined = examined + n
      if state == 'more' then break end
      if state == 'ambiguous' then
        defer(runId, now + ${RETENTION_RECHECK_MS})
        unresolved = unresolved + 1
      else
        redis.call('ZREM', FINISHED, runId)
        redis.call('ZADD', KEPT, r[2], runId)
        if not expired then removed = removed + 1 end
      end
    end
  end
  more = first_due(FINISHED) ~= nil or any_due(DEFERRED)
  return { 'ok', examined, removed, more and 1 or 0, unresolved }
end

-- ------------------------------------------------------------ task runs

-- Steps 1 to 3, then the seal. Returns the items examined and 'sealed',
-- 'more' (progress stored), 'deferred', 'unresolved', 'skipped' or 'later'.
local function begin_deletion(runId, index, room)
  local r = redis.call('HMGET', K.run(runId), 'status', 'completedAt', 'workflowName', 'queuePrefix', 'seq')
  local skip = not_due(runId, index, r)
  if skip then return 1, skip end
  -- The run, then at least one of its items.
  if room < 2 then return 1, 'more' end
  local P = K.runPurge(runId)

  -- 1. Payloads first, so bytes are unreadable no later than unrecoverable.
  local state, examined = expire_payloads(runId, room - 1)
  examined = examined + 1
  if state == 'more' then return examined, 'more' end
  if state == 'ambiguous' then
    defer(runId, now + ${RETENTION_RECHECK_MS})
    return examined, 'unresolved'
  end
  local p = redis.call('HMGET', P, 'done', 'unresolved', 'drecheck')
  if p[1] == '1' and p[2] == '1' and p[3] ~= '1' then
    -- A name the purge kept is looked at again, once per visit.
    redis.call('HDEL', P, 'done', 'doneAt', 'unresolved', 'waiting')
    redis.call('HSET', P, 'phase', 'streams', 'cursor', '', 'drecheck', '1')
    p[1] = nil
  end
  if p[1] ~= '1' then
    if examined >= room then return examined, 'more' end
    local n, _, done, waiting = purge_page(runId, now, room - examined)
    examined = examined + n
    if waiting then
      defer(runId, now + ${PURGE_RETRY_MS})
      return examined, 'deferred'
    end
    if not done then return examined, 'more' end
  end
  redis.call('HDEL', P, 'drecheck')
  if redis.call('HGET', P, 'unresolved') == '1' then
    defer(runId, now + ${RETENTION_RECHECK_MS})
    return examined, 'unresolved'
  end
  if examined >= room then return examined, 'more' end

  -- 2. Waits and hooks, released as at the finish.
  local n, _, released = release_run_page(runId, now, room - examined)
  examined = examined + n
  if not released or examined >= room then return examined, 'more' end
  redis.call('ZREM', K.runCleanups(), runId)
  -- What the release kept is retained; a retention that ended since is
  -- released now. A retained token keeps the run until it ends.
  local hookIds = redis.call('ZRANGE', K.runHooks(runId), 0, room - examined - 1)
  local latest = nil
  for _, hookId in ipairs(hookIds) do
    if release_hook(runId, hookId, now) == 0 then
      local untilMs = tonumber(redis.call('HGET', K.hook(runId, hookId), 'tokenRetentionUntil')) or now
      latest = math.max(latest or 0, untilMs)
    end
  end
  examined = examined + #hookIds
  if latest then
    defer(runId, latest)
    return examined, 'deferred'
  end
  if redis.call('EXISTS', K.runHooks(runId)) == 1 or examined >= room then return examined, 'more' end

  -- 3. The stream names it owns; their bytes went with the purge.
  -- SSCAN's COUNT is a hint: a set small enough to be stored compactly
  -- comes back whole, as in the purge's own stream phase.
  local reply = redis.call('SSCAN', K.runStreams(runId), redis.call('HGET', P, 'scursor') or '0',
    'COUNT', room - examined)
  for _, name in ipairs(reply[2]) do
    local o = stream_ownership(name)
    if o.state == 'exclusive' and o.owner == runId then
      redis.call('UNLINK', o.chunks, o.meta)
      redis.call('PUBLISH', K.wakeStreamChannel(name), name)
    elseif o.state ~= 'absent' and (o.owner == runId or o.runId == runId) then
      redis.call('HSET', P, 'skept', '1')
    end
  end
  examined = examined + math.max(1, #reply[2])
  if reply[1] ~= '0' then
    redis.call('HSET', P, 'scursor', reply[1])
    return examined, 'more'
  end
  redis.call('HDEL', P, 'scursor')
  if redis.call('HGET', P, 'skept') == '1' then
    redis.call('HDEL', P, 'skept')
    defer(runId, now + ${RETENTION_RECHECK_MS})
    return examined, 'unresolved'
  end
  if examined >= room then return examined, 'more' end

  -- 4. The seal.
  local status, name = r[1], r[3]
  redis.call('ZREM', K.runs(), runId)
  redis.call('ZREM', K.runsByStatus(status), runId)
  if name then
    redis.call('ZREM', K.runsByName(name), runId)
    redis.call('ZREM', K.runsByNameStatus(name, status), runId)
  end
  -- Its start hook's decision, and the token and id it reserved, while
  -- they still name this run.
  local D = K.startHook(runId)
  local token = redis.call('HGET', D, 'token')
  if token and redis.call('HGET', K.hookToken(token), 'runId') == runId then
    redis.call('DEL', K.hookToken(token))
  end
  local startHookId = 'hook_' .. string.sub(runId, 6)
  if redis.call('GET', K.hookId(startHookId)) == runId then
    redis.call('DEL', K.hookId(startHookId))
    redis.call('ZREM', K.hooks(), startHookId)
  end
  -- Its orchestrator gates: released with their owner by the purge.
  local prefixes = { unpack(ARGV, 7) }
  if r[4] then prefixes[#prefixes + 1] = r[4] end
  for _, prefix in ipairs(prefixes) do
    local gate = prefix .. runId
    redis.call('DEL', K.queueGate(gate), K.queueGateWaiting(gate))
    redis.call('ZREM', K.queueGateDrains(), gate)
  end
  redis.call('DEL', D, K.run(runId), K.orchestration(runId), K.runCleanup(runId), K.snapshot(runId))
  redis.call('ZREM', K.runPurges(), runId)
  redis.call('ZREM', FINISHED, runId)
  redis.call('ZREM', KEPT, runId)
  redis.call('ZREM', DEFERRED, runId)
  redis.call('HSET', P, 'deletedAt', S.num(now), 'dphase', 'events', 'dcursor', '0', 'dseq', r[5] or '0')
  redis.call('ZADD', DELETING, S.num(now), runId)
  return examined + 1, 'sealed'
end

-- 5. The rest of a sealed run's keys, from its stored phase. Returns the
-- items examined and 'deleted' or 'more'.
local function finish_deletion(runId, room)
  local P = K.runPurge(runId)
  local d = redis.call('HMGET', P, 'dphase', 'dcursor', 'expiredAt', 'deletedAt', 'dseq')
  if not d[1] or not d[4] then
    -- Finished already, or never sealed: nothing of it is left to do.
    redis.call('ZREM', DELETING, runId)
    return 1, 'skipped'
  end
  local phase, cursor = d[1], d[2] or '0'
  local examined = 0
  while examined < room do
    local left = room - examined
    if phase == 'events' then
      -- Every entity id the log names: its correlation list, and a wait,
      -- tombstone, step or hook of that id. The log's slots are dense from
      -- 1 to the run's seq (recorded at the seal), paged by slot.
      local from, seq = tonumber(cursor) or 0, tonumber(d[5]) or 0
      local to = math.min(seq, from + left)
      local metas = {}
      if to > from then
        local slots = {}
        for slot = from + 1, to do slots[#slots + 1] = slot end
        metas = redis.call('HMGET', K.events(runId), unpack(slots))
      end
      local seen = {}
      for _, json in ipairs(metas) do
        local ok, meta = false, nil
        if json then ok, meta = pcall(cjson.decode, json) end
        local cid = ok and type(meta) == 'table' and meta.correlationId or nil
        if type(cid) == 'string' and not seen[cid] then
          seen[cid] = true
          local hook = K.hook(runId, cid)
          if redis.call('EXISTS', hook) == 1 then
            S.delete_hook(runId, cid, redis.call('HGET', hook, 'token') or nil)
          end
          redis.call('DEL', K.correlation(runId, cid), K.wait(runId, cid), K.claimed(runId, cid), K.step(runId, cid))
        end
      end
      examined = examined + math.max(1, to - from)
      cursor = tostring(to)
      if to >= seq then
        redis.call('DEL', K.events(runId), K.eventData(runId), K.claimed(runId, 'hook_' .. string.sub(runId, 6)))
        phase, cursor = 'steps', '0'
      end
    elseif phase == 'steps' or phase == 'resumes' or phase == 'hooks' then
      local index = phase == 'steps' and K.steps(runId) or phase == 'resumes' and K.runResumes(runId) or K.runHooks(runId)
      local ids = redis.call('ZRANGE', index, 0, left - 1)
      for _, id in ipairs(ids) do
        if phase == 'steps' then
          redis.call('DEL', K.step(runId, id))
        elseif phase == 'resumes' then
          redis.call('DEL', K.resume(runId, id))
        else
          S.delete_hook(runId, id, redis.call('HGET', K.hook(runId, id), 'token') or nil)
        end
      end
      if #ids > 0 then redis.call('ZREM', index, unpack(ids)) end
      examined = examined + math.max(1, #ids)
      if #ids < left then
        phase = phase == 'steps' and 'resumes' or phase == 'resumes' and 'hooks' or 'waits'
      end
    elseif phase == 'waits' then
      local ids = redis.call('SPOP', K.waits(runId), left)
      for _, id in ipairs(ids) do redis.call('DEL', K.wait(runId, id)) end
      examined = examined + math.max(1, #ids)
      if #ids < left then phase = 'final' end
    else
      redis.call('DEL', K.created(runId), K.runStreams(runId), K.runMessages(runId), K.steps(runId),
        K.runResumes(runId), K.runHooks(runId), K.waits(runId), K.snapshot(runId), K.runCleanup(runId))
      -- The fence: while it lasts, its id is not created or written again.
      local expiredAt = d[3] or d[4]
      redis.call('DEL', P)
      redis.call('HSET', P, 'expiredAt', expiredAt, 'deletedAt', d[4])
      redis.call('PEXPIRE', P, ${DELETED_RUN_FENCE_MS})
      redis.call('ZREM', DELETING, runId)
      return examined + 1, 'deleted'
    end
  end
  redis.call('HSET', P, 'dphase', phase, 'dcursor', cursor)
  return examined, 'more'
end

if task == 'runs' then
  requeue()
  while examined < budget do
    local runId = redis.call('ZRANGE', DELETING, 0, 0)[1]
    local n, outcome
    if runId then
      n, outcome = finish_deletion(runId, budget - examined)
    else
      local kept, keptAt = first_due(KEPT)
      local open, openAt = first_due(FINISHED)
      if kept and (not open or keptAt <= openAt) then
        n, outcome = begin_deletion(kept, KEPT, budget - examined)
      elseif open then
        n, outcome = begin_deletion(open, FINISHED, budget - examined)
      else
        break
      end
    end
    examined = examined + math.max(n, 1)
    if outcome == 'deleted' then
      removed = removed + 1
    elseif outcome == 'unresolved' then
      unresolved = unresolved + 1
    elseif outcome == 'more' then
      break
    end
  end
  more = redis.call('EXISTS', DELETING) == 1 or first_due(KEPT) ~= nil or
    first_due(FINISHED) ~= nil or any_due(DEFERRED)
  return { 'ok', examined, removed, more and 1 or 0, unresolved }
end

if task == 'backfill' then
  local STATUSES = ${luaLiteral([...TERMINAL_WORKFLOW_RUN_STATUSES].sort())}
  local state = K.finishedBackfill()
  local b = redis.call('HMGET', state, 'index', 'cursor', 'next')
  if not b[1] and (tonumber(b[3]) or 0) > now then
    return { 'ok', 0, 0, 0, 0 }
  end
  local i, after = tonumber(b[1]) or 1, b[2]
  while examined < budget and STATUSES[i] do
    local want = budget - examined
    local ids = redis.call('ZRANGEBYLEX', K.runsByStatus(STATUSES[i]),
      after and ('(' .. after) or '-', '+', 'LIMIT', 0, want)
    for _, runId in ipairs(ids) do
      examined = examined + 1
      after = runId
      if not redis.call('ZSCORE', FINISHED, runId) and not redis.call('ZSCORE', KEPT, runId)
          and not redis.call('ZSCORE', DEFERRED, runId) and not redis.call('ZSCORE', DELETING, runId) then
        local r = redis.call('HMGET', K.run(runId), 'status', 'completedAt')
        local at = finished_at(r[1], r[2])
        if at then redis.call('ZADD', S.run_expired(runId) and KEPT or FINISHED, S.num(at), runId) end
      end
    end
    if #ids < want then i, after = i + 1, nil end
  end
  if STATUSES[i] then
    redis.call('HSET', state, 'index', i)
    if after then redis.call('HSET', state, 'cursor', after) else redis.call('HDEL', state, 'cursor') end
    more = true
  else
    redis.call('HDEL', state, 'index', 'cursor')
    redis.call('HSET', state, 'next', S.num(now + restMs))
  end
  return { 'ok', examined, 0, more and 1 or 0, 0 }
end

return S.err('bad-request', 'Unknown retention task "' .. tostring(task) .. '"')
`;

export const RUN_RETENTION_SOURCE = [
  LUA_KEYS,
  ...PURGE_PARTS,
  LUA_PREFLIGHT_STREAMS,
  LUA_RUN_RELEASE,
  RUN_RETENTION_BODY,
] as const;
