/**
 * The `events.create` script: one call per create, so the fence, every
 * check, the slot allocation, the event and its entity change are one atomic
 * operation (contract rules 1, 2 and 8).
 *
 * ARGV[1] is the key prefix, ARGV[2] the request as JSON (built by
 * `storage/event-request.ts`), ARGV[3..] the CBOR blobs it names, in order,
 * in `req.blobs`. Lua never decodes a blob: it stores it verbatim.
 *
 * Shape: the fence, the run read, then one handler per event type
 * (`H[eventType]`). A handler returns `nil, refusal` from its checks, all of
 * them before its first write, or the outcome table after its writes:
 *
 *   { slot, meta, data, allocated, run = bool, stepId, hookId, waitId,
 *     stepCreated = bool }
 *
 * `allocated` counts the positions the request's own event took (1, or 0
 * for a write that appended nothing); a synthetic event written beside it (a
 * resilient start's `run_created`, a spec 8 lazy start's `step_created`)
 * is not counted, so an in-band write moves `seqInBand` by what the runtime
 * advances its own count by (`EventResult.allocated`).
 *
 * Event meta, in `P:{runId}:ev` per slot, is JSON: `type`, `correlationId`,
 * `createdAt` (epoch ms), `specVersion`, `resumeId`, and `x` holding the
 * eventData fields the World decided (merged over the stored blob on read).
 *
 * Per-call cost: Redis runs the whole chunk on every call, so every
 * function it defines is a closure built per call. The handlers and their
 * helpers are defined per event family (`run`, `step`, `wait`,
 * `hook`, `attr`, `rate`), only for the request's own family, and the
 * constants are baked into the source (`SCRIPT_CONSTANTS`), not sent.
 *
 * Request blobs: `req.joins` lists blobs Node sent in parts, `{ name,
 * part1, part2, ... }`, each part a blob name; the script concatenates the
 * parts back into the exact bytes Node encoded (an eventData that holds the
 * step's output is sent as its bytes around the output blob, not twice).
 *
 * Reply echo: a value in the reply (the event's data, an entity field) whose
 * bytes are a request blob's is replied as that blob's 1-based index (an
 * integer; blobs in `req.blobs` order, then joined blobs in `req.joins`
 * order), and Node uses its own copy: the bytes it sent are not sent back.
 *
 * Retention (`lua/retention.ts`): a run created with zero retention records
 * `retention = '0'`; its terminal event expires it in the same call. Once a
 * run expired (`PURGED`), no write stores a payload: an event appended to it
 * keeps its meta only, and a late step outcome clears the step's payloads.
 */
import {
  START_HOOK_ADMISSION_REJECTED,
  START_HOOK_CANDIDATE_CANCELLED,
} from '@workflow/errors';
import {
  ATTRIBUTE_MAX_PER_RUN,
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_LEGACY,
  SPEC_VERSION_MAX_SUPPORTED,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM,
  SPEC_VERSION_SUPPORTS_SLOT_IDENTITY,
  TERMINAL_STEP_STATUSES,
} from '@workflow/world';
import { LUA_RUN_RELEASE, RUN_FINISH_RELEASE_LIMIT } from './hooks.js';
import { LUA_RATE, LUA_RATE_HANDLERS } from './rate.js';
import {
  LUA_EXPIRE_RUN,
  RETENTION_STREAM_LIMIT,
  STEP_PAYLOAD_FIELDS,
} from './retention.js';
import { LUA_STORAGE, luaKeysFor, luaLiteral, luaSet } from './storage.js';
import { STREAM_OWNERSHIP_LUA } from './streams.js';

/**
 * Constants the create script decides with, read from \`@workflow/world\`
 * so Lua restates none of them, and baked into its source.
 */
export const SCRIPT_CONSTANTS = {
  maxSpec: SPEC_VERSION_MAX_SUPPORTED,
  singleOrchestrator: SPEC_VERSION_SINGLE_ORCHESTRATOR,
  inBandAtCreation: IN_BAND_SEQ_AT_RUN_CREATION,
  attrMax: ATTRIBUTE_MAX_PER_RUN,
  legacySpec: SPEC_VERSION_LEGACY,
  forceClaimSpec: SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM,
  slotIdentitySpec: SPEC_VERSION_SUPPORTS_SLOT_IDENTITY,
  admissionRejected: START_HOOK_ADMISSION_REJECTED,
  candidateCancelled: START_HOOK_CANDIDATE_CANCELLED,
  retentionStreamLimit: RETENTION_STREAM_LIMIT,
} as const;

/** Blobs shorter than this are replied as bytes, not as an index. */
export const ECHO_MIN_BYTES = 16;

const STEP_FIELDS = STEP_PAYLOAD_FIELDS.map((f) => `'${f}'`).join(', ');

/**
 * A create's request: the values its handlers read (`req`, `B`, `T`,
 * `cid`, `at`), and the event family whose handlers it defines.
 */
const CREATE_EVENT_SETUP = `
K.init(ARGV[1])
local req = cjson.decode(ARGV[2])
local blobNames = req.blobs
local B = {}
for i = 1, #blobNames do B[blobNames[i]] = ARGV[2 + i] end
local joins = req.joins
if joins ~= nil then
  for _, join in ipairs(joins) do
    local parts = {}
    for i = 2, #join do parts[i - 1] = B[join[i]] end
    B[join[1]] = table.concat(parts)
  end
end
local T = req.type
-- The event family picks which handlers this call defines.
local DEFINE = {}
local family = string.match(T, '^(%a+)_')
if family ~= nil then DEFINE[family] = true end
local runId = req.runId
local at = req.createdAt
local now = req.now
local RUN = K.run(runId)
local CREATED = K.created(runId)
local cid = req.correlationId
-- The run's payloads expired (or expire in this call): nothing is stored.
local PURGED = false
`;

/**
 * The helpers and the handlers of the families in `DEFINE`, shared by the
 * create script and the batch script (`lua/event-batch.ts`). A handler
 * reads its request from the setup's locals (`req`, `B`, `T`, `cid`,
 * `at`, `blobNames`, `joins`), so a batch sets them per item and runs
 * the very handler a single create of that item runs.
 */
export const EVENT_HANDLERS = `
local C = ${luaLiteral(SCRIPT_CONSTANTS)}
local num, err, present = S.num, S.err, S.present

-- ------------------------------------------------------------- helpers

local function conflict(message) return err('conflict', message) end
local function not_found(message) return err('world-error', message) end
local function no_run()
  return err('run-not-found', 'Workflow run "' .. runId .. '" not found', { runId = runId })
end

-- Work for a run's orchestrator that an out-of-band writer created: its
-- producer publishes a wake next, and recovery wakes the run if that wake
-- never covered this generation (\`queue_enqueue\` raises \`cgen\`). An
-- orchestrator's own in-band writes are covered by its delivery's lease.
local function record_work(target)
  local t = redis.call('TIME')
  local key = K.orchestration(target)
  redis.call('HINCRBY', key, 'wgen', 1)
  -- A start's coverage that preceded its run expires unless the run exists.
  redis.call('PERSIST', key)
  redis.call('HSET', key, 'wgenAt',
    string.format('%.0f', tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)))
end

local function is_created(kind) return redis.call('SISMEMBER', CREATED, kind .. '|' .. cid) == 1 end
local function mark_created(kind) redis.call('SADD', CREATED, kind .. '|' .. cid) end

-- Appends one event at the run's next slot (dense from 1: HINCRBY on seq
-- is the allocation) and returns its slot and meta JSON. A rate event passes
-- its meta JSON ready-made (lua/rate.ts) to keep every digit of its numbers.
local function append(eventType, correlationId, data, x, metaJson)
  local slot = redis.call('HINCRBY', RUN, 'seq', 1)
  if metaJson == nil then
    local meta = { type = eventType, correlationId = correlationId, createdAt = at, specVersion = req.specVersion }
    if x ~= nil then meta.x = x end
    metaJson = cjson.encode(meta)
  end
  redis.call('HSET', K.events(runId), slot, metaJson)
  if data ~= nil and not PURGED then redis.call('HSET', K.eventData(runId), slot, data) end
  if correlationId ~= nil then redis.call('RPUSH', K.correlation(runId, correlationId), slot) end
  return slot, metaJson
end

-- The outcome of a write whose own event was appended.
local function appended(eventType, data, x, outcome)
  local slot, meta = append(eventType, cid, data, x)
  outcome = outcome or {}
  if PURGED then data = nil end
  outcome.slot, outcome.meta, outcome.data, outcome.allocated = slot, meta, data, 1
  return outcome
end

-- The outcome of a write that converges on an event already in the log (a
-- replayed start-hook admission, a deduplicated resume): it appends nothing.
local function existing(slot, outcome)
  outcome = outcome or {}
  outcome.slot = tonumber(slot)
  outcome.meta = redis.call('HGET', K.events(runId), slot) or nil
  if S.run_expired(runId) then
    outcome.data = nil
  else
    outcome.data = redis.call('HGET', K.eventData(runId), slot) or nil
  end
  outcome.allocated = 0
  return outcome
end

-- A stale token index must never authorize a takeover of a different
-- hook. An admitted start may still have no hook row.
local function token_owner(token)
  local owner = S.hash(K.hookToken(token))
  if owner ~= nil then
    local actual = redis.call('HGET', K.hook(owner.runId, owner.hookId), 'token')
    if not actual then
      -- The SDK reserves hook_<run suffix> before the run can be read.
      if redis.call('EXISTS', K.run(owner.runId)) == 1 or
          owner.hookId ~= 'hook_' .. string.sub(owner.runId, 6) or
          redis.call('HGET', K.startHook(owner.runId), 'token') ~= token or
          not S.token_is_live(owner.runId, nil, now) then return nil end
    elseif actual ~= token then
      return nil
    end
  end
  return owner
end

-- Reusing a legacy id can hide the previous hook from the global backfill.
-- Check before writes, then retire the released owner in put_hook.
local function id_held(hookId)
  local previous = redis.call('GET', K.hookId(hookId))
  if not previous then return false end
  local untilMs = redis.call('HGET', K.hook(previous, hookId), 'tokenRetentionUntil')
  return S.token_is_live(previous, untilMs, now)
end

-- Writes a hook entity of this run, its indexes, and its token owner.
local put_hook
if req.startHook ~= nil or T == 'hook_created' then
  put_hook = function(hookId, token, retentionUntil, metadata, isWebhook, isSystem, claimedFrom)
    local previous = redis.call('GET', K.hookId(hookId))
    if previous and previous ~= runId then
      S.delete_hook(previous, hookId, redis.call('HGET', K.hook(previous, hookId), 'token'))
    end
    local fields = {
      'token', token, 'createdAt', num(at), 'specVersion', num(req.specVersion),
      'isWebhook', isWebhook and '1' or '0', 'isSystem', isSystem and '1' or '0',
    }
    if present(retentionUntil) then
      fields[#fields + 1] = 'tokenRetentionUntil'; fields[#fields + 1] = num(retentionUntil)
    end
    if metadata ~= nil then fields[#fields + 1] = 'metadata'; fields[#fields + 1] = metadata end
    if claimedFrom ~= nil then
      fields[#fields + 1] = 'claimedFrom'; fields[#fields + 1] = cjson.encode(claimedFrom)
    end
    redis.call('HSET', K.hook(runId, hookId), unpack(fields))
    redis.call('SET', K.hookId(hookId), runId)
    redis.call('ZADD', K.hooks(), 0, hookId)
    redis.call('ZADD', K.runHooks(runId), 0, hookId)
    local tokenKey = K.hookToken(token)
    redis.call('DEL', tokenKey)
    if present(retentionUntil) then
      redis.call('HSET', tokenKey, 'runId', runId, 'hookId', hookId, 'retentionUntil', num(retentionUntil))
    else
      redis.call('HSET', tokenKey, 'runId', runId, 'hookId', hookId)
    end
  end
end

local H = {}

if DEFINE.run then

-- ------------------------------------------------------ start hook admission
--
-- atomicStartHook: one immutable decision per candidate run id, in
-- P:start-hook:<runId> { decision = accepted|rejected|fenced, token,
-- conflictingRunId, until }, made in the script that creates the run, so
-- the decision, the run and its start hook are written together. \`until\`
-- is the candidate's orphan bound; the key's expiry is garbage collection
-- only, set past it.

local function admission_rejected(message, reason)
  return err('world-error', message, { status = 400, code = C.admissionRejected, reason = reason })
end

local function candidate_cancelled()
  return err('world-error',
    'Start Hook candidate "' .. runId .. '" was cancelled before its run was created',
    { status = 409, code = C.candidateCancelled })
end

local function start_hook_conflict(token, conflictingRunId)
  return err('hook-conflict', 'Hook token "' .. token .. '" is already in use by run "' .. conflictingRunId .. '"',
    { token = token, conflictingRunId = conflictingRunId })
end

-- 'create' (the caller creates the run, then admit_start_hook), 'replay'
-- (the run exists: answer with it), or nil and a refusal. A rejection is
-- recorded before it is answered: it is the candidate's decision for every
-- later attempt, not a refusal of this write alone.
local function decide_start_hook(runExists)
  local sh = req.startHook
  local D = K.startHook(runId)
  local d = S.hash(D)
  if d ~= nil then
    if d.token ~= sh.token then
      return nil, admission_rejected('Workflow run "' .. runId ..
        '" was already admitted with a different start Hook token', 'token_mismatch')
    end
    if d.decision == 'rejected' then return nil, start_hook_conflict(sh.token, d.conflictingRunId) end
    if d.decision == 'fenced' then return nil, candidate_cancelled() end
    if runExists then return 'replay' end
    -- Accepted without its run (see S.token_is_live): finish the admission.
  elseif runExists then
    -- A run created without a start hook: answered with that run, whose
    -- missing startHook tells start() the start was not idempotent.
    return 'replay'
  end
  local owner = token_owner(sh.token)
  if owner ~= nil and owner.runId ~= runId and S.token_is_live(owner.runId, owner.retentionUntil, now) then
    redis.call('HSET', D, 'decision', 'rejected', 'token', sh.token, 'conflictingRunId', owner.runId)
    redis.call('PEXPIREAT', D, num(sh.gcAt))
    return nil, start_hook_conflict(sh.token, owner.runId)
  end
  if redis.call('GET', K.hookId(sh.hookId)) ~= runId and id_held(sh.hookId) then
    return nil, conflict('Start hook id is already in use')
  end
  return 'create'
end

-- The accepted candidate's decision and start hook, written with its run.
local function admit_start_hook()
  local sh = req.startHook
  local owner = token_owner(sh.token)
  -- A previous owner that no longer holds the token is cleared, as a
  -- hook_created clears it.
  if owner ~= nil and owner.runId ~= runId then S.delete_hook(owner.runId, owner.hookId, sh.token) end
  local D = K.startHook(runId)
  redis.call('HSET', D, 'decision', 'accepted', 'token', sh.token, 'until', num(sh['until']))
  redis.call('PEXPIREAT', D, num(sh.gcAt))
  put_hook(sh.hookId, sh.token, sh.retentionUntil, B.startHookMetadata, false, false, nil)
end

-- Moves the run to status, with fields written in the same HSET. Its
-- status indexes follow; a terminal status wakes the run's waiters (a
-- signal only: waitForTerminalStatus rereads the run).
local function set_status(run, status, fields)
  if run.status ~= status then
    if run.status then
      redis.call('ZREM', K.runsByStatus(run.status), runId)
      redis.call('ZREM', K.runsByNameStatus(run.workflowName, run.status), runId)
    end
    redis.call('ZADD', K.runsByStatus(status), 0, runId)
    redis.call('ZADD', K.runsByNameStatus(run.workflowName, status), 0, runId)
  end
  redis.call('HSET', RUN, 'status', status, 'updatedAt', num(at), unpack(fields))
  run.status = status
  if S.TERMINAL_RUN[status] then redis.call('PUBLISH', K.wakeRunChannel(runId), runId) end
end

local function create_run(r)
  local fields = {
    'status', 'pending', 'deploymentId', r.deploymentId, 'workflowName', r.workflowName,
    'specVersion', num(r.specVersion), 'seqInBand', num(C.inBandAtCreation),
    'createdAt', num(at), 'updatedAt', num(at), 'attributes', r.attributes,
  }
  if present(r.encryptionPublicKey) then
    fields[#fields + 1] = 'encryptionPublicKey'; fields[#fields + 1] = r.encryptionPublicKey
  end
  -- Zero retention, decided once, at creation (\`purgesUserDataOnFinish\`).
  if r.retention == '0' then fields[#fields + 1] = 'retention'; fields[#fields + 1] = '0' end
  -- The queue prefix its creation recorded (lua/queue.ts routes its wakes).
  if B.executionContext ~= nil then
    fields[#fields + 1] = 'queuePrefix'; fields[#fields + 1] = r.queuePrefix or ''
  end
  for _, name in ipairs({ 'input', 'executionContext', 'dynamicWorkflowCode' }) do
    if B[name] ~= nil then fields[#fields + 1] = name; fields[#fields + 1] = B[name] end
  end
  -- An admitted start hook, echoed as run.startHook (without its metadata).
  if B.runStartHook ~= nil then
    fields[#fields + 1] = 'startHook'; fields[#fields + 1] = B.runStartHook
  end
  redis.call('HSET', RUN, unpack(fields))
  redis.call('ZADD', K.runs(), 0, runId)
  redis.call('ZADD', K.runsByStatus('pending'), 0, runId)
  redis.call('ZADD', K.runsByName(r.workflowName), 0, runId)
  redis.call('ZADD', K.runsByNameStatus(r.workflowName, 'pending'), 0, runId)
  record_work(runId)
end

-- A finished run's waits go (the waits set holds the ones not completed;
-- a completed wait leaves it), and every hook whose token is not retained
-- past now, freeing its token; a retained hook is indexed by its retention
-- end for maintenance (lua/hooks.ts).
${LUA_RUN_RELEASE}

${STREAM_OWNERSHIP_LUA}
${LUA_EXPIRE_RUN}

-- Zero retention deletes stream bytes by owner, so it admits a run only if
-- every name registered under its id before its creation, and its default
-- user stream, is absent or exclusively its own. Checked before any write;
-- a candidate with more names than the limit is refused, not paged. The
-- names to pin, or nil and a refusal.
local function retention_streams(r)
  -- The start-hook decision may have aged out. A pruned candidate's
  -- permanent fence also covers direct or queued starts without a hook.
  if redis.call('HEXISTS', K.runPurge(runId), 'expiredAt') == 1 then
    return nil, candidate_cancelled()
  end
  if r.retention ~= '0' then return {} end
  local function refused(name, reason)
    return nil, err('world-error', 'Zero retention needs every stream of run "' .. runId ..
      '" to be its own, and ' .. name .. ' is ' .. reason .. '. Start the run with a new id.',
      { status = 409, code = 'RETENTION_OWNERSHIP_UNPROVEN' })
  end
  local registered = K.runStreams(runId)
  if redis.call('SCARD', registered) > C.retentionStreamLimit then
    return refused('one of its streams', 'one of more than ' .. C.retentionStreamLimit .. ' written before the run')
  end
  local names = redis.call('SMEMBERS', registered)
  local seen = {}
  for _, name in ipairs(names) do seen[name] = true end
  if present(r.streamBase) and not seen[r.streamBase] then names[#names + 1] = r.streamBase end
  local owned = {}
  for _, name in ipairs(names) do
    local o = stream_ownership(name)
    o.name = name
    if o.state == 'absent' or (o.state == 'exclusive' and o.owner == runId) then
      owned[#owned + 1] = o
    else
      return refused('stream "' .. name .. '"', o.state == 'exclusive' and 'owned by another run' or o.state)
    end
  end
  return owned
end

-- Pins the names retention_streams() proved, once the run is created: no
-- other run id writes to them from now on. An absent name is reserved: an
-- empty stream the run owns exclusively, registered under the run so its
-- cleanup visits it, so a writer of another run id is refused even before
-- the run's first write.
local function pin_streams(owned)
  for _, o in ipairs(owned) do
    if o.state == 'absent' then
      redis.call('HSET', o.meta, 'access', 'exclusive', 'owner', runId, 'runId', runId, 'len', 0, 'pinned', '1')
      redis.call('SADD', K.runStreams(runId), o.name)
    elseif not o.pinned then
      redis.call('HSET', o.meta, 'pinned', '1')
    end
  end
end

H.run_created = function()
  -- An id deleted whole (lua/run-retention.ts) is not created again while
  -- its fence lasts, as for a pruned candidate below; checked before any
  -- write.
  if S.run_deleted(runId) then return nil, candidate_cancelled() end
  local exists = redis.call('EXISTS', RUN) == 1
  if req.startHook ~= nil then
    -- A start-hook candidate decided earlier (by a retry or its queued
    -- copy) is answered with its run, never EntityConflictError.
    local decision, refusal = decide_start_hook(exists)
    if refusal ~= nil then return nil, refusal end
    if decision == 'replay' then return existing(1, { run = true }) end
  elseif exists then
    return nil, conflict('Workflow run "' .. runId .. '" already exists')
  end
  local owned, refusal = retention_streams(req.run)
  if refusal ~= nil then return nil, refusal end
  create_run(req.run)
  pin_streams(owned)
  if req.startHook ~= nil then admit_start_hook() end
  return appended('run_created', B.eventData, nil, { run = true })
end

H.run_started = function(run)
  if run == nil then
    if S.run_deleted(runId) then return nil, candidate_cancelled() end
    -- Resilient start: the run_created never landed; create the run from
    -- the queued copy, its run_created at slot 1 and this start after it.
    if not req.resilient then
      -- A queued copy whose deployment strict routing cannot pin.
      if req.seedRefusal ~= nil then
        return nil, err('bad-request', req.seedRefusal, { code = 'deployment-invalid' })
      end
      return nil, no_run()
    end
    if req.startHook ~= nil then
      -- The orphan bound answers first: past it the candidate can never
      -- be created, whatever was decided.
      if req.startHook.expired then
        return nil, admission_rejected('Workflow run "' .. runId ..
          '" is too old to be admitted with a start Hook', 'expired')
      end
      local _, refusal = decide_start_hook(false)
      if refusal ~= nil then return nil, refusal end
    end
  elseif S.TERMINAL_RUN[run.status] then
    return nil, err('run-expired',
      'Workflow run "' .. runId .. '" is already in terminal state "' .. run.status .. '"',
      { runId = runId, runStatus = run.status })
  elseif run.status == 'running' then
    -- Converges on the running run and appends nothing.
    return { slot = 0, allocated = 0, run = true }
  end
  if run == nil then
    local owned, refusal = retention_streams(req.run)
    if refusal ~= nil then return nil, refusal end
    create_run(req.run)
    pin_streams(owned)
    if req.startHook ~= nil then admit_start_hook() end
    append('run_created', nil, B.runCreatedData, nil)
    run = { status = 'pending', workflowName = req.run.workflowName }
  end
  set_status(run, 'running', run.startedAt and {} or { 'startedAt', num(at) })
  return appended('run_started', nil, nil, { run = true })
end

local TERMINAL_EVENT_STATUS = {
  run_completed = 'completed', run_failed = 'failed', run_cancelled = 'cancelled',
}

local function finish_run(run)
  if run == nil then
    local D = K.startHook(runId)
    local d = T == 'run_cancelled' and S.hash(D) or nil
    if d ~= nil and d.decision == 'accepted' then
      -- A candidate admitted without its run: fenced, so no copy can
      -- create it, and its token released as for an ended run.
      redis.call('HSET', D, 'decision', 'fenced')
      if present(req.startHookId) then S.delete_hook(runId, req.startHookId, d.token) end
      return nil, candidate_cancelled()
    end
    return nil, no_run()
  end
  if S.TERMINAL_RUN[run.status] then
    if T == 'run_cancelled' and run.status == 'cancelled' then
      -- Cancelling a cancelled run records the request and changes nothing.
      return appended(T, B.eventData, nil, { run = true })
    end
    return nil, conflict('Cannot transition run from terminal state "' .. run.status .. '"')
  end
  local status = TERMINAL_EVENT_STATUS[T]
  -- Zero retention: the payloads this event carries are never stored, and
  -- the run expires with its terminal status, in this call.
  local purge = run.retention == '0'
  local fields = { 'completedAt', num(at) }
  if status == 'completed' and B.output ~= nil and not purge then
    fields[#fields + 1] = 'output'; fields[#fields + 1] = B.output
  end
  if status == 'failed' then
    if B.error ~= nil and not purge then fields[#fields + 1] = 'error'; fields[#fields + 1] = B.error end
    if present(req.errorCode) then fields[#fields + 1] = 'errorCode'; fields[#fields + 1] = req.errorCode end
  end
  set_status(run, status, fields)
  if purge then
    expire_run(runId, now, 'retention')
    PURGED = true
  end
  -- Its waits and hooks stop counting now (a write to either checks the
  -- run's status, a read the token's liveness). Releasing them is
  -- bookkeeping: one bounded page here, the rest queued for maintenance.
  local _, _, released = release_run_page(runId, now, ${RUN_FINISH_RELEASE_LIMIT})
  if not released then redis.call('ZADD', K.runCleanups(), num(now), runId) end
  -- A finished run needs no orchestration, and recovery skips it.
  redis.call('DEL', K.orchestration(runId))
  -- Once any process enabled a deletion setting, the run is indexed by
  -- its finish for it (lua/run-retention.ts), whatever this process's own
  -- settings; before that, its backfill finds the run.
  if redis.call('EXISTS', K.retentionOn()) == 1 then
    redis.call('ZADD', K.runsFinished(), num(at), runId)
  end
  return appended(T, B.eventData, nil, { run = true })
end
H.run_completed = finish_run
H.run_failed = finish_run
H.run_cancelled = finish_run

end

if DEFINE.attr then

H.attr_set = function(run)
  if run == nil then return nil, no_run() end
  if S.TERMINAL_RUN[run.status] then
    return nil, conflict('Cannot set attributes on run in terminal state "' .. run.status .. '"')
  end
  local deduped = req.workflowWriter and present(cid)
  if deduped and is_created('attr_set') then
    return nil, conflict('Attribute event "' .. cid .. '" already exists')
  end
  local merged, refusal = S.merge_attributes(
    redis.call('HGET', RUN, 'attributes') or nil, req.changes, C.attrMax)
  if refusal then return nil, refusal end
  refusal = S.retention_refusal(run.retention, req.changes, merged)
  if refusal then return nil, refusal end
  redis.call('HSET', RUN, 'attributes', merged, 'updatedAt', num(at))
  if deduped then mark_created('attr_set') end
  return appended('attr_set', B.eventData, nil, { run = true })
end

end

if DEFINE.step then

local TERMINAL_STEP = ${luaSet(TERMINAL_STEP_STATUSES)}

local function create_step()
  local fields = {
    'stepName', req.stepName, 'status', 'pending', 'attempt', '0',
    'createdAt', num(at), 'updatedAt', num(at), 'specVersion', num(req.specVersion),
  }
  if B.input ~= nil then fields[#fields + 1] = 'input'; fields[#fields + 1] = B.input end
  redis.call('HSET', K.step(runId, cid), unpack(fields))
  redis.call('ZADD', K.steps(runId), 0, cid)
  mark_created('step_created')
end

H.step_created = function(run)
  if run == nil then return nil, no_run() end
  if S.TERMINAL_RUN[run.status] then
    return nil, conflict('Cannot create new entities on run in terminal state "' .. run.status .. '"')
  end
  if is_created('step_created') then
    return nil, conflict('Step "' .. cid .. '" already created')
  end
  create_step()
  return appended('step_created', B.eventData, nil, { stepId = cid })
end

H.step_started = function(run)
  if run == nil then return nil, no_run() end
  local key = K.step(runId, cid)
  -- The step's fields this write reads (not its payloads).
  local f = redis.call('HMGET', key, 'status', 'attempt', 'startedAt', 'retryAfter')
  local step = nil
  if f[1] then step = { status = f[1], attempt = f[2], startedAt = f[3], retryAfter = f[4] } end
  if req.lazy then
    -- A lazy start is its step's exactly-once create claim.
    if S.TERMINAL_RUN[run.status] then
      return nil, conflict('Cannot create new entities on run in terminal state "' .. run.status .. '"')
    end
    if step ~= nil or is_created('step_created') then
      return nil, conflict('Step "' .. cid .. '" already created')
    end
  else
    if step == nil then return nil, not_found('Step "' .. cid .. '" not found') end
    if TERMINAL_STEP[step.status] then
      return nil, conflict('Cannot modify step in terminal state "' .. step.status .. '"')
    end
    if S.TERMINAL_RUN[run.status] then
      return nil, err('run-expired',
        'Cannot start step on run in terminal state "' .. run.status .. '"',
        { runId = runId, runStatus = run.status })
    end
    local retryAfter = tonumber(step.retryAfter)
    if retryAfter ~= nil and retryAfter > now then
      return nil, err('too-early',
        'Cannot start step "' .. cid .. '": retryAfter timestamp has not been reached yet',
        { retryAfter = math.ceil((retryAfter - now) / 1000) })
    end
  end
  local data = B.eventData
  if req.lazy then
    create_step()
    step = { attempt = '0' }
    if run.specVersion < C.singleOrchestrator then
      -- Spec 8 replay needs the step's creation as its own event, before
      -- the start; the input rides that step_created.
      append('step_created', cid, B.stepCreatedData, nil)
      data = B.eventDataWithoutInput
    end
  end
  local attempt = num((tonumber(step.attempt) or 0) + 1)
  if step.startedAt then
    redis.call('HSET', key, 'status', 'running', 'attempt', attempt, 'updatedAt', num(at))
  else
    redis.call('HSET', key, 'status', 'running', 'attempt', attempt, 'updatedAt', num(at),
      'startedAt', num(at))
  end
  if step.retryAfter then redis.call('HDEL', key, 'retryAfter') end
  return appended('step_started', data, nil, { stepId = cid, stepCreated = req.lazy })
end

-- step_completed and step_failed are accepted on a finished run: a step
-- still running when its run ended settles afterwards.
local function finish_step(run)
  if run == nil then return nil, no_run() end
  local key = K.step(runId, cid)
  local status = redis.call('HGET', key, 'status')
  if not status then return nil, not_found('Step "' .. cid .. '" not found') end
  if TERMINAL_STEP[status] then
    return nil, conflict('Cannot modify step in terminal state "' .. status .. '"')
  end
  local fields
  if PURGED then
    -- A late outcome of a step of an expired run: its transition, never its
    -- payloads, and none of the ones it held.
    fields = { 'status', T == 'step_completed' and 'completed' or 'failed' }
    redis.call('HDEL', key, ${STEP_FIELDS})
  elseif T == 'step_completed' then
    fields = { 'status', 'completed' }
    if B.output ~= nil then fields[3] = 'output'; fields[4] = B.output end
  else
    fields = { 'status', 'failed' }
    if B.error ~= nil then fields[3] = 'error'; fields[4] = B.error end
  end
  fields[#fields + 1] = 'completedAt'; fields[#fields + 1] = num(at)
  fields[#fields + 1] = 'updatedAt'; fields[#fields + 1] = num(at)
  redis.call('HSET', key, unpack(fields))
  return appended(T, B.eventData, nil, { stepId = cid })
end
H.step_completed = finish_step
H.step_failed = finish_step

H.step_retrying = function(run)
  if run == nil then return nil, no_run() end
  local key = K.step(runId, cid)
  local status = redis.call('HGET', key, 'status')
  if not status then return nil, not_found('Step "' .. cid .. '" not found') end
  if TERMINAL_STEP[status] then
    return nil, conflict('Cannot modify step in terminal state "' .. status .. '"')
  end
  if S.TERMINAL_RUN[run.status] then
    return nil, err('run-expired',
      'Cannot modify non-running step on run in terminal state "' .. run.status .. '"',
      { runId = runId, runStatus = run.status })
  end
  local fields = { 'status', 'pending', 'updatedAt', num(at) }
  if B.error ~= nil then fields[#fields + 1] = 'error'; fields[#fields + 1] = B.error end
  if present(req.retryAfter) then
    fields[#fields + 1] = 'retryAfter'; fields[#fields + 1] = num(req.retryAfter)
  else
    redis.call('HDEL', key, 'retryAfter')
  end
  redis.call('HSET', key, unpack(fields))
  return appended('step_retrying', B.eventData, nil, { stepId = cid })
end

end

if DEFINE.wait then

H.wait_created = function(run)
  if run == nil then return nil, no_run() end
  if S.TERMINAL_RUN[run.status] then
    return nil, conflict('Cannot create new entities on run in terminal state "' .. run.status .. '"')
  end
  if is_created('wait_created') then
    return nil, conflict('Wait "' .. cid .. '" already exists')
  end
  local key = K.wait(runId, cid)
  if present(req.resumeAt) then
    redis.call('HSET', key, 'status', 'waiting', 'createdAt', num(at), 'updatedAt', num(at),
      'specVersion', num(req.specVersion), 'resumeAt', num(req.resumeAt))
  else
    redis.call('HSET', key, 'status', 'waiting', 'createdAt', num(at), 'updatedAt', num(at),
      'specVersion', num(req.specVersion))
  end
  redis.call('SADD', K.waits(runId), cid)
  mark_created('wait_created')
  return appended('wait_created', B.eventData, nil, { waitId = cid })
end

H.wait_completed = function(run)
  if run == nil then return nil, no_run() end
  -- Only a single-orchestrator run's orchestrator completes its waits: it
  -- runs ahead of far-off waits on that assumption (rule 13).
  if not req.inBand and run.specVersion >= C.singleOrchestrator then
    return nil, err('world-error',
      "On a single-orchestrator run, wait_completed is written only by the run's orchestrator. Wake the run instead; its orchestrator completes the wait.",
      { status = 409, code = 'wait-completion-in-band-only' })
  end
  local key = K.wait(runId, cid)
  local status = redis.call('HGET', key, 'status')
  -- A finished run released its waits, even one its release has not
  -- deleted yet, and a completed one (which left the waits set, so its
  -- hash outlives the run) answers as released too.
  if not status or S.TERMINAL_RUN[run.status] then
    return nil, not_found('Wait "' .. cid .. '" not found')
  end
  if status == 'completed' then
    return nil, conflict('Wait "' .. cid .. '" already completed')
  end
  redis.call('HSET', key, 'status', 'completed', 'completedAt', num(at), 'updatedAt', num(at))
  redis.call('SREM', K.waits(runId), cid)
  return appended('wait_completed', B.eventData, nil, { waitId = cid })
end

end

if DEFINE.hook then

-- Appends a World-written event with no blob to another run's log (a force
-- claim's hook_disposed in the victim's), at the World clock.
local function append_to_run(target, specVersion, eventType, correlationId, x)
  local slot = redis.call('HINCRBY', K.run(target), 'seq', 1)
  redis.call('HSET', K.events(target), slot, cjson.encode({
    type = eventType, correlationId = correlationId, createdAt = now,
    specVersion = specVersion, x = x,
  }))
  redis.call('RPUSH', K.correlation(target, correlationId), slot)
end

H.hook_created = function(run)
  if run == nil then return nil, no_run() end
  if S.TERMINAL_RUN[run.status] then
    return nil, conflict('Cannot create new entities on run in terminal state "' .. run.status .. '"')
  end
  if is_created('hook_created') or id_held(cid) then
    return nil, conflict('Hook "' .. cid .. '" already created')
  end
  local owner = token_owner(req.token)
  local claimedFrom, victimRunning, victimSpec = nil, false, nil
  if owner ~= nil and S.token_is_live(owner.runId, owner.retentionUntil, now) then
    -- Held by a live hook: committed as a hook_conflict in place of the
    -- hook_created, which is an answer, not a refusal.
    if not req.force then
      return appended('hook_conflict', B.conflictData, { conflictingRunId = owner.runId })
    end
    -- hookForceClaim: take the token over.
    local victim = redis.call('HMGET', K.run(owner.runId), 'status', 'specVersion', 'workflowName', 'deploymentId')
    if not victim[1] then
      -- A start-hook candidate whose run can still be created.
      return nil, err('too-early', 'Hook token "' .. req.token ..
        '" belongs to a run that is not created yet; retry', { retryAfter = 1 })
    end
    victimRunning = not S.TERMINAL_RUN[victim[1]]
    victimSpec = tonumber(victim[2]) or C.legacySpec
    -- A running victim whose runtime cannot read a forced disposal would
    -- wait on the hook forever: decline, and say why.
    if victimRunning and victimSpec < C.forceClaimSpec then
      return appended('hook_conflict', B.conflictData,
        { conflictingRunId = owner.runId, forceRefusedReason = 'victim-spec-version' })
    end
    claimedFrom = { runId = owner.runId, hookId = owner.hookId }
    if victimRunning then
      claimedFrom.workflowName = victim[3]
      claimedFrom.deploymentId = victim[4]
      claimedFrom.runSpecVersion = victimSpec
    end
  end
  if claimedFrom ~= nil then
    -- The victim's tombstone (a later delivery to it is redirected) and,
    -- for a running victim, the disposal in its own log, both before the
    -- token moves.
    redis.call('HSET', K.claimed(owner.runId, owner.hookId), 'runId', runId, 'hookId', cid, 'token', req.token)
    if victimRunning then
      append_to_run(owner.runId, victimSpec, 'hook_disposed', owner.hookId,
        { token = req.token, forceClaimedBy = { runId = runId, hookId = cid } })
      -- The victim's orchestrator must read its disposal.
      record_work(owner.runId)
    end
  end
  if owner ~= nil then S.delete_hook(owner.runId, owner.hookId, req.token) end
  put_hook(cid, req.token, req.tokenRetentionUntil, B.metadata, req.isWebhook, req.isSystem, claimedFrom)
  mark_created('hook_created')
  return appended('hook_created', B.eventData,
    claimedFrom and { forceClaimedFrom = claimedFrom } or nil, { hookId = cid })
end

H.hook_received = function(run)
  if req.resumeId ~= nil then
    -- hookResumeDedup: a resume committed once is answered with its event,
    -- whatever happened to the hook or the run since.
    local committed = S.hash(K.resume(runId, req.resumeId))
    if committed ~= nil then
      -- An expired run's records keep their decision, not the payload's
      -- digest (lua/retention.ts).
      local digestMatches = committed.digest == req.resumeDigest
        or (committed.digest == nil and S.run_expired(runId))
      if committed.hookId ~= cid or not digestMatches
        or (committed.token or '') ~= (req.token or '') then
        return nil, err('world-error', 'Hook resume identity reused with different contents', { status = 422 })
      end
      return existing(committed.slot)
    end
  end
  local hook = redis.call('HMGET', K.hook(runId, cid), 'token', 'tokenRetentionUntil')
  -- A finished run's hook whose token is not retained is released, even
  -- before maintenance deletes it.
  local released = run ~= nil and S.TERMINAL_RUN[run.status] and hook[1]
    and not S.token_is_live(runId, hook[2] or nil, now)
  if redis.call('GET', K.hookId(cid)) ~= runId or not hook[1] or released then
    local claimed = S.hash(K.claimed(runId, cid))
    if claimed ~= nil then
      -- Taken over by a forced claim: a redirect naming the token's current
      -- owner, so resumeHook() follows the token.
      local successor = S.hash(K.hookToken(claimed.token)) or claimed
      return nil, err('hook-force-claimed', 'Hook "' .. cid .. '" was taken over by another run', {
        token = present(req.token) and req.token or claimed.token,
        claimedByRunId = successor.runId, claimedByHookId = successor.hookId,
      })
    end
    return nil, err('hook-not-found', 'Hook not found', { token = cid })
  end
  if run == nil then
    if redis.call('HGET', K.startHook(runId), 'decision') == 'accepted' then
      -- A start hook admitted without its run, which may still appear.
      return nil, err('too-early', 'Workflow run "' .. runId .. '" is admitted but not created yet; retry',
        { retryAfter = 1 })
    end
    return nil, no_run()
  end
  if S.TERMINAL_RUN[run.status] then
    return nil, err('run-expired',
      'Workflow run "' .. runId .. '" is already in a terminal state',
      { runId = runId, runStatus = run.status })
  end
  if req.resumeId == nil then return appended('hook_received', B.eventData) end
  local metaJson = cjson.encode({
    type = 'hook_received', correlationId = cid, createdAt = at,
    specVersion = req.specVersion, resumeId = req.resumeId,
  })
  local slot = append('hook_received', cid, B.eventData, nil, metaJson)
  local record = { 'slot', slot, 'hookId', cid, 'digest', req.resumeDigest }
  if present(req.token) then record[#record + 1] = 'token'; record[#record + 1] = req.token end
  redis.call('HSET', K.resume(runId, req.resumeId), unpack(record))
  redis.call('ZADD', K.runResumes(runId), 0, req.resumeId)
  return { slot = slot, meta = metaJson, data = B.eventData, allocated = 1 }
end

-- Allowed on a finished run: it frees the token at once, retention or not.
H.hook_disposed = function(run)
  if run == nil then return nil, no_run() end
  local hook = redis.call('HMGET', K.hook(runId, cid), 'token', 'tokenRetentionUntil')
  local token = hook[1]
  -- A finished run already released a hook whose token it does not retain.
  if not token or (S.TERMINAL_RUN[run.status] and not S.token_is_live(runId, hook[2] or nil, now)) then
    return nil, conflict('Hook "' .. cid .. '" already disposed')
  end
  S.delete_hook(runId, cid, token)
  return appended('hook_disposed', B.eventData)
end

end

if DEFINE.rate then

-- Rate limits (spec 10): the algorithm ports, then H.rate_created and
-- H.rate_acquired.
${LUA_RATE}
${LUA_RATE_HANDLERS}

end

-- --------------------------------------------- shared by create and batch

-- The fence, from the run's 'seq' and 'seqInBand' fields: a stale in-band
-- writer touches nothing and hears 412, never a refusal about state the
-- current writer created (rule 8). nil when the expected count holds.
local function fence_refusal(seqField, seqInBandField, expected)
  local seq = tonumber(seqField) or 0
  local seqInBand = tonumber(seqInBandField) or C.inBandAtCreation
  if seqInBand == expected then return nil end
  return err('in-band-superseded',
    'In-band write on run ' .. runId .. ' expected seqInBand ' .. expected ..
    ', but the run is at ' .. seqInBand ..
    '. Another orchestrator wrote in-band events this one has not seen; stop writing and redeliver.',
    { seq = seq, seqInBand = seqInBand })
end

-- The run fields every write reads, in this order.
local RUN_FIELDS = { 'status', 'specVersion', 'startedAt', 'workflowName', 'seq', 'seqInBand',
  'retention', 'expiredAt' }

-- The run a handler reads, from RUN_FIELDS' values: nil when there is none,
-- or nil and a refusal for a run of a newer spec. Sets PURGED.
local function run_of(f)
  if not f[1] then return nil end
  local run = { status = f[1], specVersion = tonumber(f[2]) or 0, startedAt = f[3] or nil, workflowName = f[4],
    retention = f[7] or nil }
  PURGED = f[8] ~= false and f[8] ~= nil
  if run.specVersion > C.maxSpec then
    return nil, err('run-not-supported', 'Run requires a newer World',
      { runSpecVersion = run.specVersion, worldSpecVersion = C.maxSpec })
  end
  return run
end

local WAKES_ORCHESTRATOR = {
  hook_received = true, step_completed = true, step_failed = true, wait_completed = true,
}

-- After a committed outcome: an out-of-band outcome the run's orchestrator
-- must read next. A step settling after its run finished needs none.
local function after_commit(run, outcome)
  if WAKES_ORCHESTRATOR[T] and not req.inBand and outcome.allocated > 0 and
      run ~= nil and not S.TERMINAL_RUN[run.status] then
    record_work(runId)
  end
end

-- A committed outcome's reply: { 'ok', slot, meta, data, allocated, run,
-- step, hook, wait, stepCreated }. A value whose bytes are a request blob's
-- (ARGV[2 + base + i]) is replied as that blob's 1-based index (the
-- header's reply echo).
local function reply_of(outcome, base)
  local echo = {}
  for i = 1, #blobNames do
    local value = ARGV[2 + base + i]
    if #value >= ${ECHO_MIN_BYTES} and echo[value] == nil then echo[value] = i end
  end
  if joins ~= nil then
    for j, join in ipairs(joins) do
      local value = B[join[1]]
      if echo[value] == nil then echo[value] = #blobNames + j end
    end
  end
  local function entity(present_, key)
    if not present_ then return {} end
    local flat = redis.call('HGETALL', key)
    for i = 2, #flat, 2 do
      local index = echo[flat[i]]
      if index ~= nil then flat[i] = index end
    end
    return flat
  end
  local data = outcome.data
  return {
    'ok',
    outcome.slot,
    outcome.meta or '',
    data and (echo[data] or data) or '',
    outcome.allocated,
    entity(outcome.run, RUN),
    entity(outcome.stepId, K.step(runId, outcome.stepId or '')),
    entity(outcome.hookId, K.hook(runId, outcome.hookId or '')),
    entity(outcome.waitId, K.wait(runId, outcome.waitId or '')),
    outcome.stepCreated and 1 or 0,
  }
end
`;

const CREATE_EVENT_MAIN = `
-- ------------------------------------------------------------------ main

local run = nil
if T ~= 'run_created' then
  local f = redis.call('HMGET', RUN, unpack(RUN_FIELDS))
  -- The fence comes first (rule 8).
  if req.fenced then
    local stale = fence_refusal(f[5], f[6], req.expectedSeqInBand)
    if stale ~= nil then return stale end
  end
  local unsupported
  run, unsupported = run_of(f)
  if unsupported ~= nil then return unsupported end
  -- A run deleted whole answers as one that never existed and takes no
  -- write, not even a deduplicated resume's replay (run_started answers
  -- in its handler).
  if run == nil and T ~= 'run_started' and S.run_deleted(runId) then return no_run() end
end

local handler = H[T]
if handler == nil then return err('bad-request', 'Unsupported event type "' .. T .. '"') end
local outcome, refusal = handler(run)
if refusal ~= nil then return refusal end

if req.inBand and T ~= 'run_created' and outcome.allocated > 0 then
  redis.call('HINCRBY', RUN, 'seqInBand', outcome.allocated)
end
after_commit(run, outcome)
return reply_of(outcome, 0)
`;

const CREATE_EVENT_BODY =
  CREATE_EVENT_SETUP + EVENT_HANDLERS + CREATE_EVENT_MAIN;

export const CREATE_EVENT_SOURCE = [
  luaKeysFor(LUA_STORAGE, CREATE_EVENT_BODY),
  LUA_STORAGE,
  CREATE_EVENT_BODY,
] as const;
