import { TERMINAL_WORKFLOW_RUN_STATUSES } from '@workflow/world';
import { DEFAULT_DEPLOYMENT_ID } from '../config.js';
import { receiptScript } from '../operations.js';
import { luaScript } from '../redis.js';
import { LUA_KEYS } from './keys.js';
import { LUA_RUN_EXPIRED, luaSet } from './storage.js';

/** How long a start's coverage outlives a run that is never created. */
const ORPHAN_COVERAGE_TTL_MS = 24 * 60 * 60_000;

/** Maximum gate queues advanced by one maintenance turn. */
export const GATE_DRAIN_LIMIT = 16;

/**
 * A paused delivery target's first pause; each later one doubles, up to
 * {@link TARGET_HOLD_MAX_MS}. The pause key expires
 * {@link TARGET_HOLD_GRACE_MS} after its pause ends.
 */
export const TARGET_HOLD_BASE_MS = 5_000;
export const TARGET_HOLD_MAX_MS = 5 * 60_000;
export const TARGET_HOLD_GRACE_MS = 10 * 60_000;
/** How often a paused target's other messages recheck while its probe runs. */
export const TARGET_PROBE_RECHECK_MS = 1_000;

/**
 * Queue scripts. Every script takes the key prefix as `ARGV[1]` and reads
 * the clock from Redis `TIME` (D10: leases need one clock across
 * processes). Message hash fields (`P:q:msg:<id>`):
 *
 * - `queue`, `prefix`: the queue name and its queue prefix.
 * - `body`: the JSON body as Node encoded it (only legacy gate recovery decodes it).
 * - `createdAt`: first enqueue, epoch ms. Stable across redeliveries.
 * - `deliveries`: claims of the message (queue deliveries). `handoffs`:
 *   deliveries that ended in a handoff. `reruns`: coalesced re-runs.
 *   Reported `deliveryCount = deliveries + reruns`,
 *   `attempt = deliveries - handoffs` (rule 15).
 * - `failures`, `authRefusals`, `connectFailures`: counters for the retry
 *   backoff, the auth refusal bound and the pre-connect transport bound.
 *   `attemptBase`, `refusalBase`, `connectBase`: their values when the
 *   message was last redriven; budgets count from them, history is kept.
 * - `windowAt`: the first claim since enqueue or the last redrive (Redis
 *   ms): the start of the minimum redelivery span of a spec 9+ step message.
 * - `lastError`: the last failure's reason code.
 * - `parkedGen`, `parkedAt`, `parkedReason`: the latest parking, while
 *   `state` is `parked` (indexed in `P:q:parked`; never claimed, never
 *   expired). `redrivenGen`, `redrives`: the parkings that were redriven.
 * - `idem`: the idempotency key, deleted with the message.
 * - `headers`: the caller's headers as JSON.
 * - `gate`: the run gate id (queue prefix + run id) for a spec 9
 *   orchestrator message, decided in Node (rule 18); absent otherwise.
 * - `runId`: the run a message belongs to (any message with a run id but a
 *   health check: orchestrator, step, any spec), and `start`: `1` for a
 *   run's start message (`runInput`), which may precede its run. Absent on
 *   rows written before them: a redrive reads the body instead.
 * - `dep`: the deployment that must run the message, a cache of its run's
 *   stored `deploymentId`. Before the run is stored, a run's message holds
 *   only the send's hints (`runInput`, `runContext`, `hookInput`,
 *   `opts.deploymentId`), or `''`; a message without a run holds its hint,
 *   else the sender's own. The run decides whenever the row is claimed by a
 *   strict consumer, becomes due, or is repaired (`routeOf`). A routable
 *   `dep` (see `routable`) also indexes the row in `P:q:dd:<dep>` and
 *   `P:q:dd:<dep>:<prefix>`, the only indexes a strict consumer claims from.
 * - `claimedAt`: when the current delivery was claimed (Redis ms), so a
 *   late answer of a delivery that predates a target's pause cannot end it.
 * - `coalesce`: `1` when the message may be coalesced into its run's
 *   running delivery (rule 19). `rerun`: `1` when a delivery of it covers
 *   coalesced wakes with re-runs (not an `invoke` request).
 * - `wakeResume`: the message's own hook-resume timing (JSON), handed to
 *   the holder when it is coalesced. `rerunResume`: the timing a re-run or
 *   handoff of this message absorbed; `consumed`: `1` once a re-run or a
 *   handoff took coalesced wakes, so the body drops its own timing.
 * - `state` (`due` | `inflight` | `gated` | `pending` | `parked`), `lease` (while in flight),
 *   `rerunsThisHold` (re-runs since the claim that began this hold of the
 *   gate; a hold's re-runs all run inside that claim, so its
 *   `invocationStartedAt` is the claiming process's clock, kept in Node).
 *
 * Gate hash (`P:q:gate:<gate>`): `owner` (message id), `pending` (wakes
 * coalesced into the owner), `wake` (one pending message id),
 * `resume` (the first coalesced timing),
 * `coalesce` (whether the owner covers wakes with re-runs). It exists only
 * while owned. `P:q:gate:<gate>:waiting` lists the messages that wait for
 * the gate without being coalesced.
 *
 * Target hold (`P:q:hold:<queuePrefix>`): `until` (Redis ms), `reason`,
 * `level` (pauses so far), `since` (when the current pause began),
 * `probe` and `probeLease` (the message, and the exact lease, delivered to
 * test the target once a pause ends). Claims defer the prefix's other
 * messages to `until`, and while the probe's lease holds (the heartbeat
 * renews it with `until`), past `until` too. The probe is taken only by a
 * message actually claimed; a lost lease (expired, released) frees it.
 * A valid handler answer for the prefix deletes the hold, unless its
 * delivery was claimed before the pause began.
 *
 * Settle scripts are fenced on the lease token: a delivery that lost its
 * lease (expired and reclaimed, or released by `close()`) changes nothing.
 *
 * Retention (`lua/retention.ts`): every message with a `runId` is indexed
 * in `P:{runId}:msgs` from its enqueue until it is deleted. A message of a
 * run whose payloads expired is never written and never delivered: its body
 * may carry the run's input, a step input or a resume payload.
 */
export const QUEUE_COMMON = `
${LUA_RUN_EXPIRED}

local function nowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function fmt(n) return string.format('%.0f', n) end

local function present(v) return v ~= false and v ~= nil and v ~= '' end

local function wake() redis.call('PUBLISH', K.wakeQueueChannel(), '1') end

-- A message becomes due at \`at\` (epoch ms, Redis clock): consumers move
-- their poll timer up to it instead of claiming now.
local function wakeAt(at) redis.call('PUBLISH', K.wakeQueueChannel(), fmt(at)) end

-- wake() for a message due after delayMs, else wakeAt() its due time.
local function wakeDue(now, delayMs)
  if delayMs <= 0 then wake() else wakeAt(now + delayMs) end
end

-- Whether a deployment id can name a deployment index: a real build's id,
-- never the shared default, an unresolved 'latest' or a separator.
local function routable(d)
  return present(d) and #d <= 128 and d ~= '${DEFAULT_DEPLOYMENT_ID}' and d ~= 'latest'
    and string.match(d, '^[%w%._@%-]+$') ~= nil
end

-- Whether a hint can pin one build, as strict routing's own check
-- (config.ts \`isStrictDeploymentId\`): no version tag.
local function pinnable(d)
  return type(d) == 'string' and routable(d) and string.find(d, '@', 1, true) == nil
end

-- The deployment that must run a message (\`dep\`), rewritten when it
-- changed, and the one the row named before (false: none). A run's stored
-- deployment is authoritative: a row written before its run existed holds
-- only what its send named, or nothing, and keeps that only while the run
-- is not stored. A row without a run (a health check, a custom message)
-- keeps its own. A row written before routing reads its run from its body,
-- once, and records it.
local function routeOf(mk)
  local m = redis.call('HMGET', mk, 'dep', 'runId')
  local old, runId = m[1], m[2]
  -- A row written before routing (no \`dep\` at all) holds its hint only in
  -- its body: a start's \`runInput\`, a step's \`runContext\`, a legacy
  -- resume's \`hookInput\`. Read once, and only a pinnable build's id.
  local legacyHint = ''
  if not old then
    local ok, body = pcall(cjson.decode, redis.call('HGET', mk, 'body') or '')
    if ok and type(body) == 'table' and body.__healthCheck ~= true then
      if not present(runId) and type(body.runId) == 'string' then
        runId = body.runId
        redis.call('HSET', mk, 'runId', runId)
        if body.runInput ~= nil then redis.call('HSET', mk, 'start', '1') end
      end
      for _, f in ipairs({'runInput', 'runContext', 'hookInput'}) do
        local v = body[f]
        if type(v) == 'table' and pinnable(v.deploymentId) then
          legacyHint = v.deploymentId
          break
        end
      end
    end
  end
  local d = old or legacyHint
  if present(runId) then
    d = redis.call('HGET', K.run(runId), 'deploymentId') or d
  end
  if d ~= old then redis.call('HSET', mk, 'dep', d) end
  return d, old
end

-- The global set remains authoritative, including during a rolling upgrade.
local function indexDue(id, p, at, d)
  local score = fmt(at)
  redis.call('ZADD', K.queueDue(), score, id)
  redis.call('ZADD', K.queueDueByPrefix(p), score, id)
  if routable(d) then
    redis.call('ZADD', K.queueDueByDeployment(d), score, id)
    redis.call('ZADD', K.queueDueByDeploymentPrefix(d, p), score, id)
  end
end

local function removeDue(id, p, d)
  redis.call('ZREM', K.queueDue(), id)
  if p then redis.call('ZREM', K.queueDueByPrefix(p), id) end
  if routable(d) then
    redis.call('ZREM', K.queueDueByDeployment(d), id)
    if p then redis.call('ZREM', K.queueDueByDeploymentPrefix(d, p), id) end
  end
end

-- routeOf(), taking the row out of the deployment indexes it left: a
-- deployment index holds only rows whose \`dep\` names it.
local function reroute(id, mk, p)
  local d, old = routeOf(mk)
  if d ~= old and routable(old) then
    redis.call('ZREM', K.queueDueByDeployment(old), id)
    if p then redis.call('ZREM', K.queueDueByDeploymentPrefix(old, p), id) end
  end
  return d, old
end

-- Every transition to due (a requeue, a lapsed lease, a gate's wake, a
-- handoff, a redrive) routes the row by its run as it is now.
local function makeDue(id, at)
  local mk = K.queueMessage(id)
  local p = redis.call('HGET', mk, 'prefix')
  redis.call('ZREM', K.queueInflight(), id)
  if not p then return end
  indexDue(id, p, at, (reroute(id, mk, p)))
  redis.call('HDEL', mk, 'lease')
  redis.call('HSET', mk, 'state', 'due')
end

-- An expired score can remain until the next claim sweeps it. Commands
-- delayed in transit have no authority in that interval either.
local function leaseLive(id)
  local expiry = redis.call('ZSCORE', K.queueInflight(), id)
  return expiry and tonumber(expiry) > nowMs()
end

-- The message key when lease still holds the message in flight, else nil.
local function leased(id, lease)
  local mk = K.queueMessage(id)
  if redis.call('HGET', mk, 'lease') ~= lease then return nil end
  if not leaseLive(id) then return nil end
  return mk
end

-- leased(), also returning the message fields named after lease (one
-- HMGET): \`mk, values\`, values in argument order.
local function leasedWith(id, lease, ...)
  local mk = K.queueMessage(id)
  local m = redis.call('HMGET', mk, 'lease', ...)
  if m[1] ~= lease then return nil end
  if not leaseLive(id) then return nil end
  return mk, {select(2, unpack(m))}
end

-- idem: the message's \`idem\` field when the caller read it already.
local function deleteMessage(id, idem)
  local mk = K.queueMessage(id)
  if idem == nil then idem = redis.call('HGET', mk, 'idem') end
  if present(idem) and redis.call('GET', K.queueIdempotency(idem)) == id then
    redis.call('DEL', K.queueIdempotency(idem))
  end
  local m = redis.call('HMGET', mk, 'prefix', 'dep', 'runId')
  removeDue(id, m[1], m[2])
  redis.call('DEL', mk)
  redis.call('ZREM', K.queueInflight(), id)
  if present(m[3]) then redis.call('ZREM', K.runMessages(m[3]), id) end
end

-- The caller owns the lease, has observed its expiry, or is removing
-- an unclaimed row. Do not release a pending wake for an expired run.
local function discardExpired(id, gate)
  if present(gate) then
    local gk = K.queueGate(gate)
    local g = redis.call('HMGET', gk, 'owner', 'wake')
    if g[1] == id then
      -- Its gate held only this run's messages: nothing of it runs again.
      redis.call('UNLINK', gk, K.queueGateWaiting(gate))
      redis.call('ZREM', K.queueGateDrains(), gate)
    elseif g[2] == id then
      -- The coalesced wake it carried is covered by nothing: none is due.
      redis.call('HSET', gk, 'pending', 0)
      redis.call('HDEL', gk, 'wake', 'resume')
    end
  end
  redis.call('ZREM', K.queueParked(), id)
  deleteMessage(id)
end

-- Older messages predate both the run field and the deployment hint.
-- Recover the run before an expiry decision, including on shared claims.
local function messageRun(mk, runId, dep)
  if present(runId) or dep then return runId end
  routeOf(mk)
  return redis.call('HGET', mk, 'runId')
end

local function settleExpired(id, mk)
  local m = redis.call('HMGET', mk, 'runId', 'dep', 'gate')
  local runId = messageRun(mk, m[1], m[2])
  if not present(runId) or not run_expired(runId) then return false end
  discardExpired(id, m[3])
  return true
end

local function ownGate(gk, id, rerun)
  redis.call('HSET', gk, 'owner', id, 'pending', 0, 'coalesce', rerun or '0')
end

-- Only one waiter can run. Reserve the FIFO head before making it due,
-- so new arrivals cannot overtake it or push it back onto the tail.
-- A stale head also costs just one pop. The claim pump continues the list.
local function advanceGate(gate, now)
  local gk, wk = K.queueGate(gate), K.queueGateWaiting(gate)
  local drains = K.queueGateDrains()
  local owner = redis.call('HGET', gk, 'owner')
  if not owner then
    local id = redis.call('LPOP', wk)
    if id then
      local m = redis.call('HMGET', K.queueMessage(id), 'gate', 'state', 'rerun', 'prefix')
      if m[1] == gate and m[2] == 'gated' and m[4] then
        ownGate(gk, id, m[3])
        owner = id
        makeDue(id, now)
        wake()
      end
    end
  end
  if redis.call('LLEN', wk) == 0 then
    redis.call('ZREM', drains, gate)
  else
    -- Settlement normally advances the queue. Do not poll a busy gate
    -- continuously while its owner runs or waits to be reclaimed.
    redis.call('ZADD', drains, fmt(owner and now + 30000 or now), gate)
  end
end

-- Old gates have a count but no surviving message. Synthesize only a
-- stamped log read, never a copy of the owner's start, hook or wait input.
local function legacyWake(gate, id, now)
  local m = redis.call('HMGET', K.queueMessage(id), 'queue', 'prefix', 'body', 'lease', 'dep')
  local body = cjson.decode(m[3])
  local version = (type(body.runInput) == 'table' and body.runInput.specVersion)
    or (type(body.runContext) == 'table' and body.runContext.specVersion)
    or body.runSpecVersion
  assert(type(version) == 'number' and version >= 9 and m[2] .. body.runId == gate,
    'Invalid legacy gate identity')
  local wid = 'msg_' .. redis.sha1hex(id .. ':' .. m[4])
  redis.call('HSET', K.queueMessage(wid), 'queue', m[1], 'prefix', m[2],
    'body', cjson.encode({runId = body.runId, runSpecVersion = version}),
    'gate', gate, 'createdAt', fmt(now), 'so', 1, 'coalesce', 1, 'rerun', 1,
    'deliveries', 0, 'handoffs', 0, 'reruns', 0, 'failures', 0, 'authRefusals', 0,
    'runId', body.runId)
  -- The owner's deployment; without one, makeDue reads it from the run.
  if m[5] then redis.call('HSET', K.queueMessage(wid), 'dep', m[5]) end
  redis.call('ZADD', K.runMessages(body.runId), 0, wid)
  return wid
end

-- Called only after lease validation. Reruns and handoffs cover the pending
-- signal. All other exits from ownership must publish it independently.
local function finishGate(gate, id, now, covered)
  if not present(gate) then return false end
  local gk = K.queueGate(gate)
  local g = redis.call('HMGET', gk, 'owner', 'pending', 'wake', 'resume')
  if g[1] ~= id then return false end
  local wid, resume = g[3], g[4]
  if wid then
    local m = redis.call('HMGET', K.queueMessage(wid), 'gate', 'state')
    -- Never delete or requeue another owner's message via a stale pointer.
    if m[1] ~= gate or m[2] ~= 'pending' then wid = false end
  end
  if covered then
    if wid then deleteMessage(wid) end
    redis.call('HSET', gk, 'pending', 0)
    redis.call('HDEL', gk, 'wake', 'resume')
  else
    if tonumber(g[2] or '0') > 0 then
      if not wid then wid = legacyWake(gate, id, now) end
      if present(resume) then
        redis.call('HSET', K.queueMessage(wid), 'wakeResume', resume,
          'rerunResume', resume, 'consumed', 1)
      end
      makeDue(wid, now)
      wake()
    end
    redis.call('DEL', gk)
    advanceGate(gate, now)
  end
  return resume
end

-- A delivery target answered validly: it is no longer paused. mk: the
-- answered message; a delivery claimed no later than the pause began
-- proves nothing about the target since (absent: the operator's redrive).
local function clearHold(p, mk)
  if not present(p) then return end
  local hk = K.queueTargetHold(p)
  if mk then
    local claimedAt = tonumber(redis.call('HGET', mk, 'claimedAt') or '')
    local since = tonumber(redis.call('HGET', hk, 'since') or '')
    if claimedAt and since and claimedAt <= since then return end
  end
  redis.call('DEL', hk)
end

-- Pauses a misconfigured target and returns when the pause ends. Only the
-- target's probe, or a failure after the pause ended, lengthens it: the
-- refusals of deliveries already in flight count once.
local function holdTarget(p, id, now, reason)
  local hk = K.queueTargetHold(p)
  local h = redis.call('HMGET', hk, 'until', 'probe', 'probeLease')
  local untilMs = tonumber(h[1] or '')
  if h[2] ~= id then
    if untilMs and untilMs > now then return untilMs end
    -- Another message's probe still runs: its answer decides.
    if present(h[2]) and present(h[3]) and leased(h[2], h[3]) then
      return math.max(untilMs or now, now)
    end
  end
  local level = redis.call('HINCRBY', hk, 'level', 1)
  local ms = math.min(${TARGET_HOLD_MAX_MS},
    ${TARGET_HOLD_BASE_MS} * 2 ^ math.min(level - 1, 20))
  untilMs = now + ms
  redis.call('HSET', hk, 'until', fmt(untilMs), 'reason', reason, 'probe', '',
    'since', fmt(now))
  redis.call('HDEL', hk, 'probeLease')
  redis.call('PEXPIREAT', hk, fmt(untilMs + ${TARGET_HOLD_GRACE_MS}))
  return untilMs
end

-- A failed delivery due again after delayMs (later while its target is
-- paused), its gate released meanwhile. hold: '' leaves the target's pause
-- as it is, 'clear' ends it, anything else is the reason to pause it.
local function retryLater(mk, id, now, gate, p, delayMs, counter, uncount, hold, lastError)
  -- First: a legacy gate's recovery can raise before anything below writes.
  finishGate(gate, id, now, false)
  local due = now + delayMs
  local held = ''
  if hold == 'clear' then
    clearHold(p, mk)
  elseif hold ~= '' then
    local untilMs = holdTarget(p, id, now, hold)
    held = fmt(untilMs)
    if untilMs > due then due = untilMs end
  end
  if counter ~= '' then redis.call('HINCRBY', mk, counter, 1) end
  if uncount then redis.call('HINCRBY', mk, 'deliveries', -1) end
  if lastError ~= '' then redis.call('HSET', mk, 'lastError', lastError) end
  makeDue(id, due)
  wakeDue(now, due - now)
  return held
end

-- A handoff: the same message at once, keeping its gate, not an attempt.
-- The next delivery reads the log, so it covers the wakes coalesced so far.
local function handOff(mk, id, now)
  redis.call('HINCRBY', mk, 'handoffs', 1)
  local resume = finishGate(redis.call('HGET', mk, 'gate'), id, now, true)
  if present(resume) then
    redis.call('HSET', mk, 'rerunResume', resume, 'consumed', 1)
  end
  makeDue(id, now)
  wake()
end
`;

/**
 * ARGV: prefix, messageId, queueName, queuePrefix, body, idempotencyKey,
 * headersJson, gate, singleOrchestrator, coalesce, rerun, wakeResume,
 * delayMs[, runId, start[, deploymentHint, senderDeployment, strict,
 * covers[, recoverGraceMs[, legacyPrefix]]]]. Reply: `{ 'ok', messageId, created }`
 * (`created` is `0` when the idempotency key names a live message, whose
 * id is returned).
 *
 * Routing (`dep`): the run's stored `deploymentId` wins; with `strict`
 * (`1`), a hint naming another deployment is refused before any write. A
 * message of a run not stored yet takes only its hint (or `''`); one
 * without a run takes its hint, else `senderDeployment`.
 *
 * Queue: an orchestrator wake (`covers`) of a stored run that recorded a
 * queue prefix (`queuePrefix`) and names its workflow is written to that
 * prefix, gate included, whatever prefix it was sent to; one naming another
 * queue covers nothing.
 *
 * Coverage: an immediate message that `covers` (`1`: an orchestrator wake
 * of a run on its own queue; not a step, a health check, a wait hop or an invocation) raises the run's `cgen` to its
 * `wgen` (see `Keys.orchestration`): its delivery reads the log after
 * every write recorded so far. A start that precedes its run covers the
 * run's creation (generation 1). A delayed message covers nothing new.
 *
 * `recoverGraceMs` makes this a recovery wake: it is written only for a
 * live run whose `wgen` passed `cgen` at least that long ago, or that has
 * no generations at all (a run written before them, reconciled once), and
 * answers `{ 'ok', '', 0, 'covered' | 'recent' | 'skipped' }` otherwise.
 * The comparison and the write are one script: concurrent sweeps create
 * at most one wake per uncovered generation.
 *
 * Wake channel payloads: `1` claims now; an epoch-ms due time (a delayed
 * enqueue or requeue) moves consumers' poll timers up to it.
 */
export const QUEUE_ENQUEUE = receiptScript(
  'queue_enqueue',
  QUEUE_COMMON,
  `
local TERMINAL_RUN = ${luaSet(TERMINAL_WORKFLOW_RUN_STATUSES)}
local id, queue, qprefix, body = ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local idem, headers, gate = ARGV[6], ARGV[7], ARGV[8]
local so, coalesce, rerun, resume = ARGV[9], ARGV[10], ARGV[11], ARGV[12]
local delayMs = tonumber(ARGV[13])
-- Optional: earlier callers send thirteen or fifteen arguments.
local runId, start = ARGV[14] or '', ARGV[15] or ''
local hint, sender, strict = ARGV[16] or '', ARGV[17] or '', ARGV[18] == '1'
local covers = ARGV[19] == '1'
local recoverGrace = tonumber(ARGV[20] or '')

local runDep, runStatus, runPrefix, runName = false, false, false, false
if runId ~= '' then
  local r = redis.call('HMGET', K.run(runId), 'deploymentId', 'status',
    'queuePrefix', 'workflowName')
  runDep, runStatus, runPrefix, runName = r[1], r[2], r[3], r[4]
end
-- Validated before any write: a pinned run runs on its own deployment.
if strict and present(runDep) and hint ~= '' and hint ~= runDep then
  return {'err', 'bad-request', 'Queue message for run "' .. runId ..
    '" names deployment "' .. hint .. '", but the run is pinned to "' .. runDep .. '"',
    cjson.encode({code = 'deployment-conflict'})}
end
-- An orchestrator wake of a stored run covers its work only on the run's
-- own queue: its workflow's name, and the prefix its creation recorded
-- (\`queuePrefix\`; none recorded: any). A wake the SDK sent to its
-- producer's default namespace (a resume, a forced claim of another run's
-- hook) moves to the run's prefix, gate included, before anything is
-- written; a message on any other queue name (a custom queue carrying a
-- run id) stays where it was sent and covers nothing.
if covers and runStatus then
  if not present(runName) or queue ~= qprefix .. runName then
    -- Neither absorb a real wake into a custom delivery nor the reverse.
    covers, coalesce, rerun = false, '0', '0'
  else
    if not runPrefix and redis.call('HEXISTS', K.run(runId), 'executionContext') == 1 then
      -- No message or coverage until Node resolves the legacy CBOR context.
      if not ARGV[21] then return {'ok', '', 0, 'needs-prefix'} end
      runPrefix = ARGV[21]
      redis.call('HSET', K.run(runId), 'queuePrefix', runPrefix)
    end
    if present(runPrefix) and runPrefix ~= qprefix then
      qprefix = runPrefix
      queue = runPrefix .. runName
      if gate ~= '' then gate = runPrefix .. runId end
    end
  end
end
-- A message of a run follows its stored run; before the run exists, only
-- what the send names (a start's \`runInput\`, \`opts.deploymentId\`), else
-- no deployment until the run is stored: claims and the index repair then
-- route it by the run. The sender's own deployment is never assumed for it.
-- A message without a run goes where it names, else to its sender.
local dep
if runId ~= '' then
  dep = present(runDep) and runDep or hint
else
  dep = hint ~= '' and hint or sender
end

local orch = runId ~= '' and K.orchestration(runId) or ''
local now = nowMs()
if recoverGrace then
  if not runStatus or TERMINAL_RUN[runStatus] then return {'ok', '', 0, 'skipped'} end
  local o = redis.call('HMGET', orch, 'wgen', 'wgenAt', 'cgen')
  if o[1] then
    if (tonumber(o[1]) or 0) <= (tonumber(o[3]) or 0) then
      return {'ok', '', 0, 'covered'}
    end
    if (tonumber(o[2]) or 0) + recoverGrace > now then return {'ok', '', 0, 'recent'} end
  else
    -- Written before generations: its state is unknown. One wake, then
    -- tracked like any other run.
    redis.call('HSET', orch, 'wgen', 1, 'wgenAt', fmt(now), 'legacy', 1)
    redis.call('PERSIST', orch)
  end
end

-- A run whose payloads expired takes no message: its body could carry
-- them again (a late wake, a resend), and nothing is left to deliver to.
if runId ~= '' and run_expired(runId) then return {'ok', id, 0, 'expired'} end

if idem ~= '' then
  local existing = redis.call('GET', K.queueIdempotency(idem))
  if existing and redis.call('EXISTS', K.queueMessage(existing)) == 1 then
    return {'ok', existing, 0}
  end
end

local mk = K.queueMessage(id)
-- One HSET for every field.
local h = {'queue', queue, 'prefix', qprefix, 'body', body,
  'createdAt', fmt(now), 'deliveries', 0, 'handoffs', 0, 'reruns', 0,
  'failures', 0, 'authRefusals', 0, 'so', so, 'state', 'due'}
local function put(f, v) h[#h + 1] = f; h[#h + 1] = v end
if idem ~= '' then
  put('idem', idem)
  redis.call('SET', K.queueIdempotency(idem), id)
end
if headers ~= '' then put('headers', headers) end
if gate ~= '' then
  put('gate', gate); put('coalesce', coalesce); put('rerun', rerun)
end
if resume ~= '' then put('wakeResume', resume) end
if runId ~= '' then
  put('runId', runId)
  if start == '1' then put('start', '1') end
end
put('dep', dep)
redis.call('HSET', mk, unpack(h))
if runId ~= '' then redis.call('ZADD', K.runMessages(runId), 0, id) end
indexDue(id, qprefix, now + delayMs, dep)
wakeDue(now, delayMs)

if covers and delayMs <= 0 and orch ~= '' then
  if runStatus then
    local o = redis.call('HMGET', orch, 'wgen', 'cgen')
    -- A run without generations stays unknown, for recovery to reconcile.
    if o[1] and not TERMINAL_RUN[runStatus] and
        (tonumber(o[2]) or 0) < (tonumber(o[1]) or 0) then
      redis.call('HSET', orch, 'cgen', o[1])
    end
  elseif start == '1' then
    if (tonumber(redis.call('HGET', orch, 'cgen') or '0') or 0) < 1 then
      redis.call('HSET', orch, 'cgen', 1)
    end
    -- Gone with a start that never creates its run.
    if redis.call('HEXISTS', orch, 'wgen') == 0 then
      redis.call('PEXPIRE', orch, ${ORPHAN_COVERAGE_TTL_MS})
    end
  end
end
if recoverGrace then return {'ok', id, 1, 'recovered'} end
return {'ok', id, 1}
`
);

/**
 * Repair a bounded batch of ZSCAN pairs. The scan runs outside Lua because
 * COUNT is a hint. Only advance the shared cursor after the last batch,
 * and never overwrite another worker's progress. Repeated pages are safe.
 * Every row is routed by its run as stored now (`routeOf`): one written
 * before routing, or before its run, or under a stale hint moves to its
 * run's deployment indexes, even when no process of the build it named
 * runs, and that build is woken. Replies the queue prefixes of rows it
 * indexed.
 */
export const QUEUE_REPAIR = luaScript(
  'queue_repair',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local cursor, nextCursor = ARGV[2], ARGV[3]
local changed = {'ok'}
local now
for i = 4, #ARGV, 2 do
  local id, score = ARGV[i], ARGV[i + 1]
  if redis.call('ZSCORE', K.queueDue(), id) == score then
    local mk = K.queueMessage(id)
    local m = redis.call('HMGET', mk, 'prefix', 'state')
    if m[1] and m[2] == 'due' then
      local added = redis.call('ZADD', K.queueDueByPrefix(m[1]), 'CH', score, id)
      -- By its run as stored now, whether or not the build it named before
      -- (or none) runs: delayed rows too.
      local d, old = reroute(id, mk, m[1])
      if routable(d) then
        redis.call('ZADD', K.queueDueByDeployment(d), score, id)
        added = added + redis.call('ZADD', K.queueDueByDeploymentPrefix(d, m[1]), 'CH', score, id)
        if d ~= old then
          now = now or nowMs()
          wakeDue(now, tonumber(score) - now)
        end
      end
      if added > 0 then changed[#changed + 1] = m[1] end
    else
      redis.call('ZREM', K.queueDue(), id)
    end
  end
end
local key = K.queueRepairCursor()
if nextCursor ~= '' and (redis.call('GET', key) or '0') == cursor then
  if nextCursor ~= '0' then
    redis.call('SET', key, nextCursor)
  elseif cursor ~= '0' then
    redis.call('DEL', key)
  end
end
return changed
`
);

/** Fields of a claimed message, in reply order after `id` and `lease`. */
export const CLAIMED_FIELDS = [
  'queue',
  'prefix',
  'body',
  'createdAt',
  'deliveries',
  'handoffs',
  'reruns',
  'failures',
  'authRefusals',
  'headers',
  'gate',
  'so',
  'rerun',
  'consumed',
  'rerunResume',
  'connectFailures',
  'windowAt',
  'attemptBase',
  'refusalBase',
  'connectBase',
] as const;

/**
 * Lapsed leases one claim returns to due, at most, so a claim after a crash
 * with many messages in flight does not hold Redis for long. A claim that
 * hits it reports `nextDueMs` = now, and the next claim recovers the rest.
 */
export const CLAIM_RECOVER_LIMIT = 500;

/** Message fields a claim reads, in one HMGET: the reply's, then the gate's. */
const CLAIM_READ_FIELDS = [
  ...CLAIMED_FIELDS,
  'coalesce',
  'wakeResume',
  'state',
  'dep',
  'runId',
];
/** The Lua (1-based) index of `field` in {@link CLAIM_READ_FIELDS}. */
const at = (field: string) => CLAIM_READ_FIELDS.indexOf(field) + 1;

/**
 * Returns expired leases to due (at most {@link CLAIM_RECOVER_LIMIT}), then
 * claims up to `max` due messages, applying the run gate (rules 18-19) to
 * gated ones.
 *
 * ARGV: prefix, max, visibilityMs, scanLimit, leaseToken, allPrefixes
 * (`1`/`0`, followed by `:<deployment>` for a strict consumer), then the
 * queue prefixes this process can deliver when not all. A strict consumer
 * claims only from its deployment's indexes, and only messages whose run (as
 * stored now, else the row's `dep`) is that deployment, over HTTP as in
 * process; it moves any other to its own deployment's indexes.
 * Reply: `{ 'ok', nextDueMs | '', { id, lease, ...CLAIMED_FIELDS }... }`.
 */
export const QUEUE_CLAIM = luaScript(
  'queue_claim',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local max = tonumber(ARGV[2])
local vt = tonumber(ARGV[3])
local scanLimit = tonumber(ARGV[4])
local token = ARGV[5]
local all = string.sub(ARGV[6], 1, 1) == '1'
local dep = string.sub(ARGV[6], 3)
local strict = dep ~= ''
-- Each index, with the queue prefix its messages must have (nil: any).
local indexes, expects = {}, {}
if all then
  indexes[1] = strict and K.queueDueByDeployment(dep) or K.queueDue()
else
  for i = 7, #ARGV do
    local n = i - 6
    indexes[n] = strict and K.queueDueByDeploymentPrefix(dep, ARGV[i])
      or K.queueDueByPrefix(ARGV[i])
    expects[n] = ARGV[i]
  end
end
local fields = {${CLAIM_READ_FIELDS.map((f) => `'${f}'`).join(', ')}}
local nReply = ${CLAIMED_FIELDS.length}
local F_PREFIX, F_GATE, F_DELIVERIES = ${at('prefix')}, ${at('gate')}, ${at('deliveries')}
local F_RERUN, F_COALESCE, F_RESUME = ${at('rerun')}, ${at('coalesce')}, ${at('wakeResume')}
local F_WINDOW, F_DEP, F_RUN = ${at('windowAt')}, ${at('dep')}, ${at('runId')}

local now = nowMs()

-- Paused targets by queue prefix: false, or { until, probing }. Once a
-- pause ended, the first message this script actually claims probes the
-- target, under its lease; the others recheck every
-- ${TARGET_PROBE_RECHECK_MS} ms while that lease holds, so a successful
-- probe releases them at once and a lost one is replaced.
local holds = {}
local function holdOf(p)
  local h = holds[p]
  if h ~= nil then return h end
  local v = redis.call('HMGET', K.queueTargetHold(p), 'until', 'probe',
    'probeLease')
  local untilMs = tonumber(v[1] or '')
  if not untilMs then
    h = false
  elseif present(v[2]) and present(v[3]) then
    -- A probe runs exactly as long as its lease holds.
    if leased(v[2], v[3]) then h = {untilMs, true} else h = {now, false} end
  else
    -- No probe, or one claimed before probes carried their lease.
    h = {untilMs, present(v[2]) and untilMs > now}
  end
  holds[p] = h
  return h
end

-- false: the message may be claimed (as the probe, when the prefix has a
-- pause that ended); else when to look at it again.
local function pausedUntil(p)
  local h = holdOf(p)
  if not h then return false end
  if h[2] then
    if h[1] > now then return math.min(h[1], now + ${TARGET_PROBE_RECHECK_MS}) end
    return now + ${TARGET_PROBE_RECHECK_MS}
  end
  if h[1] <= now then return false end
  return h[1]
end

-- The message being claimed takes the probe of its prefix's ended pause.
local function takeProbe(p, id, lease)
  if not holds[p] then return end
  local untilMs = now + vt
  local hk = K.queueTargetHold(p)
  redis.call('HSET', hk, 'until', fmt(untilMs), 'probe', id, 'probeLease', lease)
  redis.call('PEXPIREAT', hk, fmt(untilMs + ${TARGET_HOLD_GRACE_MS}))
  holds[p] = {untilMs, true}
end

-- A lapsed lease: the delivery died or stalled. Its message is due again,
-- keeping its gate, and its next delivery is counted (rule 15). Bounded:
-- the next claim recovers the rest.
local recoverLimit = ${CLAIM_RECOVER_LIMIT}
local expired = redis.call('ZRANGEBYSCORE', K.queueInflight(), '-inf', fmt(now),
  'LIMIT', 0, recoverLimit)
for _, id in ipairs(expired) do makeDue(id, now) end

-- Settlement may have stopped at stale list entries. Resume even on a
-- maintenance-only poll, without relying on a publish or a particular worker.
local drains = redis.call('ZRANGEBYSCORE', K.queueGateDrains(), '-inf', fmt(now),
  'LIMIT', 0, ${GATE_DRAIN_LIMIT})
for _, gate in ipairs(drains) do advanceGate(gate, now) end

local claimed = {}
local function claim(id, index, expected, score)
  local mk = K.queueMessage(id)
  -- Old consumers can remove or reschedule a message without updating
  -- its prefix index. Never take an orphan, another prefix or deployment,
  -- or a future row.
  local derived = expected or strict
  local canonical = score
  if derived then canonical = redis.call('ZSCORE', K.queueDue(), id) end
  local m = redis.call('HMGET', mk, unpack(fields))
  if not m[F_PREFIX] or m[${at('state')}] ~= 'due' then
    redis.call('ZREM', index, id)
    removeDue(id, m[F_PREFIX], m[F_DEP])
    return
  end
  -- Never delivered once its run's payloads expired: deleted instead.
  local runId = messageRun(mk, m[F_RUN], m[F_DEP])
  if present(runId) and run_expired(runId) then
    redis.call('ZREM', index, id)
    discardExpired(id, m[F_GATE])
    return
  end
  -- A row from a writer that predates the per-run index (a process not
  -- upgraded yet) is indexed here, so a purge of its run finds it wherever
  -- this delivery leaves it: retried, parked, or held by a lapsed lease.
  if present(runId) then redis.call('ZADD', K.runMessages(runId), 0, id) end
  if derived then
    if (expected and m[F_PREFIX] ~= expected) or not canonical then
      redis.call('ZREM', index, id)
      return
    end
    if strict then
      -- The run's stored deployment decides, not the row's copy: a row
      -- written before its run, or under a stale hint, moves to the run's
      -- deployment indexes (none for an unpinned id: an isolated drain)
      -- and its build is woken.
      local d = reroute(id, mk, m[F_PREFIX])
      m[F_DEP] = d
      if d ~= dep then
        redis.call('ZREM', index, id)
        if routable(d) then
          indexDue(id, m[F_PREFIX], tonumber(canonical), d)
          wakeDue(now, tonumber(canonical) - now)
        end
        return
      end
    end
    if canonical ~= score then
      redis.call('ZADD', index, canonical, id)
      if tonumber(canonical) > now then return end
    end
  end
  -- A paused target's messages stay due, deferred until its pause ends.
  local paused = pausedUntil(m[F_PREFIX])
  if paused then
    indexDue(id, m[F_PREFIX], paused, m[F_DEP])
    return
  end
  local take = true
  local gate = m[F_GATE]
  if present(gate) then
    local gk = K.queueGate(gate)
    local owner = redis.call('HGET', gk, 'owner')
    local held = present(owner) and owner ~= id
      and redis.call('EXISTS', K.queueMessage(owner)) == 1
    local draining = not owner and redis.call('ZSCORE', K.queueGateDrains(), gate)
    if held or draining then
      take = false
      removeDue(id, m[F_PREFIX], m[F_DEP])
      if m[F_COALESCE] == '1' and redis.call('HGET', gk, 'coalesce') == '1' then
        -- Keep one original message and its live key off both due indexes.
        -- Later signals contribute timing but need no additional delivery.
        redis.call('HINCRBY', gk, 'pending', 1)
        if present(m[F_RESUME]) and redis.call('HEXISTS', gk, 'resume') == 0 then
          redis.call('HSET', gk, 'resume', m[F_RESUME])
        end
        if redis.call('HSETNX', gk, 'wake', id) == 1 then
          redis.call('HSET', mk, 'state', 'pending')
        else
          deleteMessage(id)
        end
      else
        redis.call('RPUSH', K.queueGateWaiting(gate), id)
        redis.call('HSET', mk, 'state', 'gated')
      end
    else
      if owner ~= id then
        redis.call('DEL', gk)
        ownGate(gk, id, m[F_RERUN])
      end
    end
  end
  if take then
    local lease = token .. ':' .. (#claimed + 1)
    local deliveries = fmt((tonumber(m[F_DELIVERIES] or '0') or 0) + 1)
    removeDue(id, m[F_PREFIX], m[F_DEP])
    redis.call('ZADD', K.queueInflight(), fmt(now + vt), id)
    takeProbe(m[F_PREFIX], id, lease)
    local h = {'deliveries', deliveries, 'lease', lease, 'state', 'inflight',
      'claimedAt', fmt(now)}
    if present(gate) then h[#h + 1] = 'rerunsThisHold'; h[#h + 1] = 0 end
    if not present(m[F_WINDOW]) then
      m[F_WINDOW] = fmt(now)
      h[#h + 1] = 'windowAt'; h[#h + 1] = m[F_WINDOW]
    end
    redis.call('HSET', mk, unpack(h))
    m[F_DELIVERIES] = deliveries
    local row = {id, lease}
    for i = 1, nReply do row[#row + 1] = m[i] or '' end
    claimed[#claimed + 1] = row
  end
end

-- Start at the worker's rotating first prefix. Share one bounded scan
-- across the indexes, passing unused capacity on to the next prefix.
local remaining = scanLimit
for i, index in ipairs(indexes) do
  if #claimed >= max or remaining <= 0 then break end
  local limit = math.ceil(remaining / (#indexes - i + 1))
  local candidates = redis.call('ZRANGEBYSCORE', index, '-inf', fmt(now),
    'WITHSCORES', 'LIMIT', 0, limit)
  remaining = remaining - #candidates / 2
  for j = 1, #candidates, 2 do
    if #claimed >= max then break end
    claim(candidates[j], index, expects[i], candidates[j + 1])
  end
end

local nextDue = ''
local function consider(index)
  local first = redis.call('ZRANGE', index, 0, 0, 'WITHSCORES')
  if first[2] and (nextDue == '' or tonumber(first[2]) < tonumber(nextDue)) then
    nextDue = first[2]
  end
end
consider(K.queueInflight())
consider(K.queueGateDrains())
if max > 0 then
  for _, index in ipairs(indexes) do consider(index) end
end
if #expired >= recoverLimit then nextDue = fmt(now) end
local reply = {'ok', nextDue}
for _, row in ipairs(claimed) do reply[#reply + 1] = row end
return reply
`
);

/**
 * Acknowledges a delivery. When the message holds its run gate, may re-run
 * (`allowRerun`), and wakes were coalesced into it, answers `rerun` instead
 * (same lease, renewed); once `maxReruns` re-runs of this hold are used up
 * it hands the message off instead, so the pending wakes are still covered.
 *
 * ARGV: prefix, messageId, lease, allowRerun, maxReruns, visibilityMs.
 * Reply: `{ 'ok', 'acked' }`, `{ 'ok', 'rerun', reruns, rerunResume }`,
 * `{ 'ok', 'handoff' }` or `{ 'ok', 'lost' }`.
 */
export const QUEUE_ACK = luaScript(
  'queue_ack',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local id, lease = ARGV[2], ARGV[3]
local allowRerun = ARGV[4] == '1'
local maxReruns = tonumber(ARGV[5])
local vt = tonumber(ARGV[6])
local mk, m = leasedWith(id, lease, 'gate', 'idem', 'rerunsThisHold', 'reruns', 'prefix')
if not mk then return {'ok', 'lost'} end
local now = nowMs()
local gate, idem = m[1], m[2]
if settleExpired(id, mk) then return {'ok', 'acked'} end
clearHold(m[5], mk)
local thisHold = tonumber(m[3] or '0') or 0

-- After one rerun, let an older FIFO waiter go next. Otherwise an endless
-- stream of wakes could keep the gate through successive handoffs. The
-- ordinary release below schedules the uncovered signal independently.
if allowRerun and present(gate) and
    (thisHold == 0 or redis.call('LLEN', K.queueGateWaiting(gate)) == 0) then
  local gk = K.queueGate(gate)
  local g = redis.call('HMGET', gk, 'owner', 'pending')
  if g[1] == id and (tonumber(g[2] or '0') or 0) > 0 then
    if thisHold >= maxReruns then
      handOff(mk, id, now)
      return {'ok', 'handoff'}
    end
    local resume = finishGate(gate, id, now, true)
    local reruns = (tonumber(m[4] or '0') or 0) + 1
    redis.call('HSET', mk, 'reruns', fmt(reruns), 'rerunsThisHold',
      fmt(thisHold + 1), 'consumed', 1)
    if present(resume) then
      redis.call('HSET', mk, 'rerunResume', resume)
    else
      redis.call('HDEL', mk, 'rerunResume')
      resume = ''
    end
    redis.call('ZADD', K.queueInflight(), 'XX', fmt(now + vt), id)
    return {'ok', 'rerun', reruns, resume}
  end
end

finishGate(gate, id, now, false)
deleteMessage(id, idem)
return {'ok', 'acked'}
`
);

/**
 * A spec 9 handoff (`{ timeoutSeconds: 0 }`): the same message due at once,
 * keeping its gate, ahead of the run's waiting messages.
 * ARGV: prefix, messageId, lease. Reply: `{ 'ok', 'handoff' | 'lost' }`.
 */
export const QUEUE_HANDOFF = luaScript(
  'queue_handoff',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local id, lease = ARGV[2], ARGV[3]
local mk = leased(id, lease)
if not mk or settleExpired(id, mk) then return {'ok', 'lost'} end
clearHold(redis.call('HGET', mk, 'prefix'), mk)
handOff(mk, id, nowMs())
return {'ok', 'handoff'}
`
);

/**
 * Puts a delivered message back to due after `delayMs`, releasing its gate
 * meanwhile: a `{ timeoutSeconds }` reschedule or a retry after a failure.
 * `counter` names a field to increment (`failures`, `authRefusals`,
 * `connectFailures`, or empty); `uncount` = `1` takes the delivery back (it
 * reached no handler). `hold`: empty, `clear` (the target answered validly)
 * or a reason code that pauses the target (the message is due no earlier
 * than the pause's end). `lastError`: the failure's reason code, or empty.
 *
 * ARGV: prefix, messageId, lease, delayMs, counter, uncount[, hold,
 * lastError].
 * Reply: `{ 'ok', 'requeued', pausedUntil | '' }` or `{ 'ok', 'lost' }`.
 */
export const QUEUE_REQUEUE = luaScript(
  'queue_requeue',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local id, lease = ARGV[2], ARGV[3]
local delayMs = tonumber(ARGV[4])
local counter, uncount = ARGV[5], ARGV[6] == '1'
local mk, m = leasedWith(id, lease, 'gate', 'prefix')
if not mk or settleExpired(id, mk) then return {'ok', 'lost'} end
-- hold and lastError are optional: earlier callers send six arguments.
local held = retryLater(mk, id, nowMs(), m[1], m[2], delayMs, counter,
  uncount, ARGV[7] or '', ARGV[8] or '')
return {'ok', 'requeued', held}
`
);

/**
 * Gives a delivery's message back at once without settling it (`close()`):
 * it keeps its gate and its delivery count, so the next delivery reports a
 * count above this one's. ARGV: prefix, messageId, lease.
 */
export const QUEUE_RELEASE = luaScript(
  'queue_release',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local id, lease = ARGV[2], ARGV[3]
local mk = leased(id, lease)
if not mk or settleExpired(id, mk) then return {'ok', 'lost'} end
makeDue(id, nowMs())
wake()
return {'ok', 'released'}
`
);

/**
 * Heartbeat: renews every lease still held, and a paused target's pause
 * with its probe's lease, so a slow probe stays the only delivery to its
 * target. ARGV: prefix, visibilityMs, then `messageId, lease` pairs.
 * Reply: `{ 'ok', lostLease... }`: the leases no longer held. A lease
 * token names one claim, so a stale renewal never matches a later claim of
 * the same message.
 */
export const QUEUE_EXTEND = luaScript(
  'queue_extend',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local vt = tonumber(ARGV[2])
local now = nowMs()
local reply = {'ok'}
for i = 3, #ARGV, 2 do
  local id, lease = ARGV[i], ARGV[i + 1]
  local mk = leased(id, lease)
  if mk and not settleExpired(id, mk) then
    redis.call('ZADD', K.queueInflight(), 'XX', fmt(now + vt), id)
    local hk = K.queueTargetHold(redis.call('HGET', mk, 'prefix') or '')
    local h = redis.call('HMGET', hk, 'probe', 'probeLease', 'until')
    if h[1] == id and h[2] == lease then
      local untilMs = math.max(tonumber(h[3] or '') or 0, now + vt)
      redis.call('HSET', hk, 'until', fmt(untilMs))
      redis.call('PEXPIREAT', hk, fmt(untilMs + ${TARGET_HOLD_GRACE_MS}))
    end
  else
    reply[#reply + 1] = lease
  end
end
return reply
`
);

/**
 * Parks a delivered message that exhausted a retry budget: kept with its
 * body, headers, live idempotency key and counters, indexed in
 * `P:q:parked`, never claimed and never expired. Its gate is released as a
 * requeue releases it, so pending wakes are delivered. A message whose
 * minimum redelivery span (`floorMs` from `windowAt`) has not passed is
 * retried after `fallbackDelayMs` instead, as `QUEUE_REQUEUE` would.
 *
 * ARGV: prefix, messageId, lease, reason, lastError, counter, uncount, hold,
 * floorMs, fallbackDelayMs. Reply: `{ 'ok', 'parked', generation,
 * parkedCount, pausedUntil | '' }`, `{ 'ok', 'requeued', pausedUntil | '' }`
 * or `{ 'ok', 'lost' }`.
 */
export const QUEUE_PARK = luaScript(
  'queue_park',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local id, lease, reason, lastError = ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local counter, uncount, hold = ARGV[6], ARGV[7] == '1', ARGV[8]
local floorMs, fallbackMs = tonumber(ARGV[9]), tonumber(ARGV[10])
local mk, m = leasedWith(id, lease, 'gate', 'prefix', 'windowAt', 'createdAt', 'dep')
if not mk or settleExpired(id, mk) then return {'ok', 'lost'} end
local now = nowMs()
local since = tonumber(m[3] or '') or tonumber(m[4] or '') or now
if floorMs > 0 and now - since < floorMs then
  return {'ok', 'requeued', retryLater(mk, id, now, m[1], m[2], fallbackMs,
    counter, uncount, hold, lastError)}
end
finishGate(m[1], id, now, false)
local held = ''
if hold == 'clear' then
  clearHold(m[2], mk)
elseif hold ~= '' then
  held = fmt(holdTarget(m[2], id, now, hold))
end
if counter ~= '' then redis.call('HINCRBY', mk, counter, 1) end
if uncount then redis.call('HINCRBY', mk, 'deliveries', -1) end
redis.call('ZREM', K.queueInflight(), id)
removeDue(id, m[2], m[5])
local generation = redis.call('HINCRBY', mk, 'parkedGen', 1)
redis.call('HDEL', mk, 'lease')
redis.call('HSET', mk, 'state', 'parked', 'parkedAt', fmt(now),
  'parkedReason', reason, 'lastError', lastError)
redis.call('ZADD', K.queueParked(), 0, id)
return {'ok', 'parked', generation, redis.call('ZCARD', K.queueParked()), held}
`
);

/**
 * Makes one parking of a message due again: an operator's decision, after
 * fixing what made it fail. Atomic and idempotent per `(messageId,
 * generation)`. A repeat returns `already-redriven` while the message
 * is active, `stale` after another parking, or `not-found` after ACK. Refuses,
 * before any write, a message of a known run (its `runId`, else its body,
 * else its gate) that reached a terminal status, or that does not exist
 * unless the message is the run's start (`ineligible`), and one whose
 * idempotency key another message took (`conflict`). A message without a
 * run (a custom message) is not checked.
 * Keeps every counter; budgets restart from them (`*Base`, `windowAt`).
 * Ends the target's pause: the operator says it is fixed.
 *
 * ARGV: prefix, messageId, generation. Reply: `{ 'ok', status }`.
 */
export const QUEUE_REDRIVE = luaScript(
  'queue_redrive',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local TERMINAL_RUN = ${luaSet(TERMINAL_WORKFLOW_RUN_STATUSES)}
local id, generation = ARGV[2], ARGV[3]
local mk = K.queueMessage(id)
local m = redis.call('HMGET', mk, 'state', 'parkedGen', 'redrivenGen', 'prefix',
  'gate', 'idem', 'deliveries', 'handoffs', 'authRefusals', 'connectFailures',
  'runId', 'start')
if not m[4] then return {'ok', 'not-found'} end
if m[1] ~= 'parked' then
  if m[3] == generation then return {'ok', 'already-redriven'} end
  return {'ok', 'stale'}
end
if m[2] ~= generation then return {'ok', 'stale'} end
local p, gate, idem = m[4], m[5], m[6]

-- The message's run: recorded at enqueue; for a row written before that,
-- read from its body (any message of a run but a health check), else from
-- its gate.
local runId, start = m[11], m[12] == '1'
if not present(runId) then
  runId = nil
  local ok, body = pcall(cjson.decode, redis.call('HGET', mk, 'body') or '')
  if ok and type(body) == 'table' and body.__healthCheck ~= true and
      type(body.runId) == 'string' then
    runId, start = body.runId, body.runInput ~= nil
  elseif present(gate) and string.sub(gate, 1, #p) == p then
    runId = string.sub(gate, #p + 1)
  end
end
if runId then
  if run_expired(runId) then return {'ok', 'ineligible'} end
  local rk = K.run(runId)
  local status = redis.call('HGET', rk, 'status')
  if status then
    if TERMINAL_RUN[status] then return {'ok', 'ineligible'} end
  elseif not start and redis.call('EXISTS', rk) == 0 then
    -- A start may precede its run; any other message's run is gone.
    return {'ok', 'ineligible'}
  end
end
if present(idem) then
  local owner = redis.call('GET', K.queueIdempotency(idem))
  if owner and owner ~= id then return {'ok', 'conflict'} end
  if not owner then redis.call('SET', K.queueIdempotency(idem), id) end
end
local attempts = (tonumber(m[7] or '0') or 0) - (tonumber(m[8] or '0') or 0)
redis.call('ZREM', K.queueParked(), id)
redis.call('HDEL', mk, 'windowAt')
redis.call('HSET', mk, 'redrivenGen', generation, 'attemptBase', fmt(attempts),
  'refusalBase', m[9] or '0', 'connectBase', m[10] or '0')
redis.call('HINCRBY', mk, 'redrives', 1)
clearHold(p)
makeDue(id, nowMs())
wake()
return {'ok', 'redriven'}
`
);

/** Fields of a parked message a listing returns, in reply order after `id`. */
export const PARKED_FIELDS = [
  'queue',
  'prefix',
  'gate',
  'createdAt',
  'windowAt',
  'parkedAt',
  'parkedReason',
  'lastError',
  'parkedGen',
  'deliveries',
  'handoffs',
  'failures',
  'authRefusals',
  'connectFailures',
  'redrives',
  'runId',
] as const;

/**
 * One page of parked messages, by message id after `cursor` (exclusive;
 * empty: from the start), at most `limit` ids scanned, optionally only one
 * queue prefix. Metadata only: never the body or headers. Read-only.
 *
 * ARGV: prefix, cursor, limit, queuePrefix | ''. Reply: `{ 'ok', total,
 * nextCursor | '', { id, ...PARKED_FIELDS }... }`.
 */
export const QUEUE_PARKED_LIST = luaScript(
  'queue_parked_list',
  LUA_KEYS,
  `
K.init(ARGV[1])
local cursor, limit, only = ARGV[2], tonumber(ARGV[3]), ARGV[4]
local index = K.queueParked()
local ids = redis.call('ZRANGE', index, cursor == '' and '-' or '(' .. cursor,
  '+', 'BYLEX', 'LIMIT', 0, limit)
local reply = {'ok', redis.call('ZCARD', index),
  #ids == limit and ids[#ids] or ''}
for _, id in ipairs(ids) do
  local m = redis.call('HMGET', K.queueMessage(id), 'state',
    ${PARKED_FIELDS.map((f) => `'${f}'`).join(', ')})
  if m[1] == 'parked' and (only == '' or m[3] == only) then
    local row = {id}
    for i = 2, #m do row[i] = m[i] or '' end
    reply[#reply + 1] = row
  end
end
return reply
`
);

/**
 * The queue's health snapshot: counts and oldest scores of bounded
 * indexes, never a scan. Read-only (`no-writes`), so it also answers while
 * Redis refuses writes for memory.
 *
 * ARGV: prefix, deployment (`''`: the global due index; else that
 * deployment's), callerNowMs (World clock, for maintenance indexes),
 * parkedSample. Reply: `{ 'ok', redisNowMs, eligible, oldestEligibleScore
 * | '', scheduled, inflight, expiredLeases, parked, oldestParkedAt | '',
 * gateDrains, recoverySweeping (0/1), cleanupBacklog, oldestCleanup | '',
 * oldestOverdueExpiry | '', oldestOverduePurge | '' }`.
 */
export const QUEUE_HEALTH = luaScript(
  'queue_health',
  '#!lua flags=no-writes',
  LUA_KEYS,
  `
K.init(ARGV[1])
local dep, callerNow, sample = ARGV[2], ARGV[3], tonumber(ARGV[4])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local nowText = string.format('%.0f', now)
local due = dep == '' and K.queueDue() or K.queueDueByDeployment(dep)
local function first(index, max)
  local row = redis.call('ZRANGEBYSCORE', index, '-inf', max, 'WITHSCORES',
    'LIMIT', 0, 1)
  return row[2] or ''
end
local eligible = redis.call('ZCOUNT', due, '-inf', nowText)
local parkedIds = redis.call('ZRANGE', K.queueParked(), 0, sample - 1)
local oldestParked = ''
for _, id in ipairs(parkedIds) do
  local at = tonumber(redis.call('HGET', K.queueMessage(id), 'parkedAt') or '')
  if at and (oldestParked == '' or at < oldestParked) then oldestParked = at end
end
local recovery = redis.call('HGET', K.queueRecovery(), 'until')
local sweeping = (tonumber(recovery or '') or 0) > now and 1 or 0
local firstCleanup = redis.call('ZRANGE', K.runCleanups(), 0, 0, 'WITHSCORES')
return {'ok', nowText, eligible, first(due, nowText),
  redis.call('ZCOUNT', due, '(' .. nowText, '+inf'),
  redis.call('ZCARD', K.queueInflight()),
  redis.call('ZCOUNT', K.queueInflight(), '-inf', nowText),
  redis.call('ZCARD', K.queueParked()),
  oldestParked == '' and '' or string.format('%.0f', oldestParked),
  redis.call('ZCARD', K.queueGateDrains()),
  sweeping,
  redis.call('ZCARD', K.runCleanups()),
  firstCleanup[2] or '',
  first(K.hookExpiry(), callerNow),
  first(K.runPurges(), callerNow)}
`
);

/**
 * The shared recovery sweep's coordinator lease (`P:q:recovery`: `owner`,
 * `until`, `cursor`, `upper`, `next`, Redis ms). One process sweeps at a time; a
 * lapsed lease is taken over with its cursor, so a sweep resumes where its
 * coordinator stopped.
 *
 * ARGV: prefix, op, token, leaseMs, then per op:
 * - `acquire`, force (`1`: an explicit start, ignoring `next`): `{ 'ok',
 *   'acquired', cursor, upper }` (`upper`: the greatest run id the sweep
 *   reads, fixed when it began), `{ 'ok', 'busy' }` or `{ 'ok', 'later' }`.
 * - `renew`, cursor: `{ 'ok', 'renewed' }` or `{ 'ok', 'lost' }`.
 * - `finish`, intervalMs: ends the sweep, the next one due after
 *   `intervalMs`. `{ 'ok', 'finished' }` or `{ 'ok', 'lost' }`.
 * - `release`: gives the lease up, keeping the cursor. `{ 'ok', 'released' }`.
 */
export const QUEUE_RECOVERY_LEASE = luaScript(
  'queue_recovery_lease',
  LUA_KEYS,
  QUEUE_COMMON,
  `
K.init(ARGV[1])
local op, token, leaseMs = ARGV[2], ARGV[3], tonumber(ARGV[4])
local key = K.queueRecovery()
local h = redis.call('HMGET', key, 'owner', 'until', 'cursor', 'next', 'upper')
local now = nowMs()
local mine = h[1] == token and (tonumber(h[2] or '') or 0) > now
if op == 'acquire' then
  if present(h[1]) and (tonumber(h[2] or '') or 0) > now then return {'ok', 'busy'} end
  if ARGV[5] ~= '1' and (tonumber(h[4] or '') or 0) > now then return {'ok', 'later'} end
  -- A sweep reads runs up to the bound fixed when it began (a sweep begun
  -- before bounds existed takes one now), so new arrivals never extend it.
  local upper = h[5]
  -- Use the actual index boundary, even for ids minted by a process
  -- whose clock is ahead of Redis. The empty string bounds an empty index.
  if not upper then upper = redis.call('ZREVRANGE', K.runs(), 0, 0)[1] or '' end
  redis.call('HSET', key, 'owner', token, 'until', fmt(now + leaseMs), 'upper', upper)
  return {'ok', 'acquired', h[3] or '', upper}
end
if op == 'renew' then
  if not mine then return {'ok', 'lost'} end
  redis.call('HSET', key, 'until', fmt(now + leaseMs), 'cursor', ARGV[5])
  return {'ok', 'renewed'}
end
if op == 'finish' then
  if not mine then return {'ok', 'lost'} end
  redis.call('HDEL', key, 'owner', 'until', 'cursor', 'upper')
  redis.call('HSET', key, 'next', fmt(now + tonumber(ARGV[5])))
  return {'ok', 'finished'}
end
if h[1] == token then redis.call('HDEL', key, 'owner', 'until') end
return {'ok', 'released'}
`
);
