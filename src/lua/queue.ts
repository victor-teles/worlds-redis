import { receiptScript } from '../operations.js';
import { luaScript } from '../redis.js';
import { LUA_KEYS } from './keys.js';

/**
 * Queue scripts. Every script takes the key prefix as `ARGV[1]` and reads
 * the clock from Redis `TIME` (D10: leases need one clock across
 * processes). Message hash fields (`P:q:msg:<id>`):
 *
 * - `queue`, `prefix`: the queue name and its queue prefix.
 * - `body`: the JSON body exactly as Node encoded it (Lua never parses it).
 * - `createdAt`: first enqueue, epoch ms. Stable across redeliveries.
 * - `deliveries`: claims of the message (queue deliveries). `handoffs`:
 *   deliveries that ended in a handoff. `reruns`: coalesced re-runs.
 *   Reported `deliveryCount = deliveries + reruns`,
 *   `attempt = deliveries - handoffs` (rule 15).
 * - `failures`, `authRefusals`: counters for the retry backoff and the
 *   auth refusal bound.
 * - `idem`: the idempotency key, deleted with the message.
 * - `headers`: the caller's headers as JSON.
 * - `gate`: the run gate id (queue prefix + run id) for a spec 9
 *   orchestrator message, decided in Node (rule 18); absent otherwise.
 * - `coalesce`: `1` when the message may be coalesced into its run's
 *   running delivery (rule 19). `rerun`: `1` when a delivery of it covers
 *   coalesced wakes with re-runs (not an `invoke` request).
 * - `wakeResume`: the message's own hook-resume timing (JSON), handed to
 *   the holder when it is coalesced. `rerunResume`: the timing a re-run or
 *   handoff of this message absorbed; `consumed`: `1` once a re-run or a
 *   handoff took coalesced wakes, so the body drops its own timing.
 * - `state` (`due` | `inflight` | `gated`), `lease` (while in flight),
 *   `rerunsThisHold` (re-runs since the claim that began this hold of the
 *   gate; a hold's re-runs all run inside that claim, so its
 *   `invocationStartedAt` is the claiming process's clock, kept in Node).
 *
 * Gate hash (`P:q:gate:<gate>`): `owner` (message id), `pending` (wakes
 * coalesced into the owner), `resume` (the first coalesced timing),
 * `coalesce` (whether the owner covers wakes with re-runs). It exists only
 * while owned. `P:q:gate:<gate>:waiting` lists the messages that wait for
 * the gate without being coalesced.
 *
 * Settle scripts are fenced on the lease token: a delivery that lost its
 * lease (expired and reclaimed, or released by `close()`) changes nothing.
 */
const QUEUE_COMMON = `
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

local function makeDue(id, at)
  redis.call('ZREM', K.queueInflight(), id)
  redis.call('ZADD', K.queueDue(), fmt(at), id)
  local mk = K.queueMessage(id)
  redis.call('HDEL', mk, 'lease')
  redis.call('HSET', mk, 'state', 'due')
end

-- The message key when lease still holds the message in flight, else nil.
local function leased(id, lease)
  local mk = K.queueMessage(id)
  if redis.call('HGET', mk, 'lease') ~= lease then return nil end
  if not redis.call('ZSCORE', K.queueInflight(), id) then return nil end
  return mk
end

-- leased(), also returning the message fields named after lease (one
-- HMGET): \`mk, values\`, values in argument order.
local function leasedWith(id, lease, ...)
  local mk = K.queueMessage(id)
  local m = redis.call('HMGET', mk, 'lease', ...)
  if m[1] ~= lease then return nil end
  if not redis.call('ZSCORE', K.queueInflight(), id) then return nil end
  return mk, {select(2, unpack(m))}
end

-- Releases the gate when id owns it; its waiting messages become due now.
local function releaseGate(gate, id, now)
  if not present(gate) then return end
  local gk = K.queueGate(gate)
  if redis.call('HGET', gk, 'owner') ~= id then return end
  redis.call('DEL', gk)
  local wk = K.queueGateWaiting(gate)
  local waiting = redis.call('LRANGE', wk, 0, -1)
  redis.call('DEL', wk)
  for _, wid in ipairs(waiting) do
    if redis.call('EXISTS', K.queueMessage(wid)) == 1 then makeDue(wid, now) end
  end
  if #waiting > 0 then wake() end
end

-- idem: the message's \`idem\` field when the caller read it already.
local function deleteMessage(id, idem)
  local mk = K.queueMessage(id)
  if idem == nil then idem = redis.call('HGET', mk, 'idem') end
  if present(idem) and redis.call('GET', K.queueIdempotency(idem)) == id then
    redis.call('DEL', K.queueIdempotency(idem))
  end
  redis.call('DEL', mk)
  redis.call('ZREM', K.queueDue(), id)
  redis.call('ZREM', K.queueInflight(), id)
end

-- Takes the wakes coalesced into the owner of gate: resets the count and
-- returns it with the first coalesced resume timing (or false).
local function takePending(gate, id)
  if not present(gate) then return 0, false end
  local gk = K.queueGate(gate)
  if redis.call('HGET', gk, 'owner') ~= id then return 0, false end
  local pending = tonumber(redis.call('HGET', gk, 'pending') or '0') or 0
  local resume = redis.call('HGET', gk, 'resume')
  redis.call('HSET', gk, 'pending', 0)
  redis.call('HDEL', gk, 'resume')
  return pending, resume
end

-- A handoff: the same message at once, keeping its gate, not an attempt.
-- The next delivery reads the log, so it covers the wakes coalesced so far.
local function handOff(mk, id, now)
  redis.call('HINCRBY', mk, 'handoffs', 1)
  local _, resume = takePending(redis.call('HGET', mk, 'gate'), id)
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
 * delayMs. Reply: `{ 'ok', messageId, created }` (`created` is `0` when the
 * idempotency key names a live message, whose id is returned).
 *
 * Wake channel payloads: `1` claims now; an epoch-ms due time (a delayed
 * enqueue or requeue) moves consumers' poll timers up to it.
 */
export const QUEUE_ENQUEUE = receiptScript(
  'queue_enqueue',
  QUEUE_COMMON,
  `
local id, queue, qprefix, body = ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local idem, headers, gate = ARGV[6], ARGV[7], ARGV[8]
local so, coalesce, rerun, resume = ARGV[9], ARGV[10], ARGV[11], ARGV[12]
local delayMs = tonumber(ARGV[13])

if idem ~= '' then
  local existing = redis.call('GET', K.queueIdempotency(idem))
  if existing and redis.call('EXISTS', K.queueMessage(existing)) == 1 then
    return {'ok', existing, 0}
  end
end

local now = nowMs()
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
redis.call('HSET', mk, unpack(h))
redis.call('ZADD', K.queueDue(), fmt(now + delayMs), id)
wakeDue(now, delayMs)
return {'ok', id, 1}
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
] as const;

/**
 * Lapsed leases one claim returns to due, at most, so a claim after a crash
 * with many messages in flight does not hold Redis for long. A claim that
 * hits it reports `nextDueMs` = now, and the next claim recovers the rest.
 */
export const CLAIM_RECOVER_LIMIT = 500;

/** Message fields a claim reads, in one HMGET: the reply's, then the gate's. */
const CLAIM_READ_FIELDS = [...CLAIMED_FIELDS, 'coalesce', 'wakeResume'];
/** The Lua (1-based) index of `field` in {@link CLAIM_READ_FIELDS}. */
const at = (field: string) => CLAIM_READ_FIELDS.indexOf(field) + 1;

/**
 * Returns expired leases to due (at most {@link CLAIM_RECOVER_LIMIT}), then
 * claims up to `max` due messages, applying the run gate (rules 18-19) to
 * gated ones.
 *
 * ARGV: prefix, max, visibilityMs, scanLimit, leaseToken, allPrefixes
 * (`1`/`0`), then the queue prefixes this process can deliver when not all.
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
local all = ARGV[6] == '1'
local allowed = {}
for i = 7, #ARGV do allowed[ARGV[i]] = true end
local fields = {${CLAIM_READ_FIELDS.map((f) => `'${f}'`).join(', ')}}
local nReply = ${CLAIMED_FIELDS.length}
local F_PREFIX, F_GATE, F_DELIVERIES = ${at('prefix')}, ${at('gate')}, ${at('deliveries')}
local F_RERUN, F_COALESCE, F_RESUME = ${at('rerun')}, ${at('coalesce')}, ${at('wakeResume')}

local now = nowMs()

-- A lapsed lease: the delivery died or stalled. Its message is due again,
-- keeping its gate, and its next delivery is counted (rule 15). Bounded:
-- the next claim recovers the rest.
local recoverLimit = ${CLAIM_RECOVER_LIMIT}
local expired = redis.call('ZRANGEBYSCORE', K.queueInflight(), '-inf', fmt(now),
  'LIMIT', 0, recoverLimit)
for _, id in ipairs(expired) do makeDue(id, now) end

local claimed = {}
if max > 0 then
  local candidates = redis.call('ZRANGEBYSCORE', K.queueDue(), '-inf', fmt(now),
    'LIMIT', 0, scanLimit)
  for _, id in ipairs(candidates) do
    if #claimed >= max then break end
    local mk = K.queueMessage(id)
    -- A restricted process checks the prefix before reading the body.
    local p = all or redis.call('HGET', mk, 'prefix')
    if p == true or p == false or allowed[p] then
      -- Every field this claim needs, once (the reply's and the gate's).
      local m = redis.call('HMGET', mk, unpack(fields))
      if m[F_PREFIX] == false then
        redis.call('ZREM', K.queueDue(), id)
      else
        local take = true
        local gate = m[F_GATE]
        if present(gate) then
          local gk = K.queueGate(gate)
          local owner = redis.call('HGET', gk, 'owner')
          local held = present(owner) and owner ~= id
            and redis.call('EXISTS', K.queueMessage(owner)) == 1
          if held then
            take = false
            redis.call('ZREM', K.queueDue(), id)
            if m[F_COALESCE] == '1' and redis.call('HGET', gk, 'coalesce') == '1' then
              -- Coalesced: acknowledged now, covered by the owner's re-run.
              redis.call('HINCRBY', gk, 'pending', 1)
              if present(m[F_RESUME]) and redis.call('HEXISTS', gk, 'resume') == 0 then
                redis.call('HSET', gk, 'resume', m[F_RESUME])
              end
              deleteMessage(id)
            else
              redis.call('RPUSH', K.queueGateWaiting(gate), id)
              redis.call('HSET', mk, 'state', 'gated')
            end
          else
            if owner ~= id then
              redis.call('DEL', gk)
              redis.call('HSET', gk, 'owner', id, 'pending', 0, 'coalesce', m[F_RERUN] or '0')
            end
          end
        end
        if take then
          local lease = token .. ':' .. (#claimed + 1)
          local deliveries = fmt((tonumber(m[F_DELIVERIES] or '0') or 0) + 1)
          redis.call('ZREM', K.queueDue(), id)
          redis.call('ZADD', K.queueInflight(), fmt(now + vt), id)
          if present(gate) then
            redis.call('HSET', mk, 'deliveries', deliveries, 'lease', lease,
              'state', 'inflight', 'rerunsThisHold', 0)
          else
            redis.call('HSET', mk, 'deliveries', deliveries, 'lease', lease,
              'state', 'inflight')
          end
          m[F_DELIVERIES] = deliveries
          local row = {id, lease}
          for i = 1, nReply do row[#row + 1] = m[i] or '' end
          claimed[#claimed + 1] = row
        end
      end
    end
  end
end

local nextDue = ''
if #expired >= recoverLimit then
  -- More lapsed leases may wait: claim again at once.
  nextDue = fmt(now)
else
  local first = redis.call('ZRANGE', K.queueDue(), 0, 0, 'WITHSCORES')
  if #first == 2 then nextDue = first[2] end
end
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
local mk, m = leasedWith(id, lease, 'gate', 'idem', 'rerunsThisHold', 'reruns')
if not mk then return {'ok', 'lost'} end
local now = nowMs()
local gate, idem = m[1], m[2]

if allowRerun and present(gate) then
  local gk = K.queueGate(gate)
  local g = redis.call('HMGET', gk, 'owner', 'pending')
  if g[1] == id and (tonumber(g[2] or '0') or 0) > 0 then
    local thisHold = tonumber(m[3] or '0') or 0
    if thisHold >= maxReruns then
      handOff(mk, id, now)
      return {'ok', 'handoff'}
    end
    local _, resume = takePending(gate, id)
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

releaseGate(gate, id, now)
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
if not mk then return {'ok', 'lost'} end
handOff(mk, id, nowMs())
return {'ok', 'handoff'}
`
);

/**
 * Puts a delivered message back to due after `delayMs`, releasing its gate
 * meanwhile: a `{ timeoutSeconds }` reschedule or a retry after a failure.
 * `counter` names a field to increment (`failures`, `authRefusals`, or
 * empty); `uncount` = `1` takes the delivery back (it reached no handler).
 *
 * ARGV: prefix, messageId, lease, delayMs, counter, uncount.
 * Reply: `{ 'ok', 'requeued' | 'lost' }`.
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
local mk, m = leasedWith(id, lease, 'gate')
if not mk then return {'ok', 'lost'} end
local now = nowMs()
if counter ~= '' then redis.call('HINCRBY', mk, counter, 1) end
if uncount then redis.call('HINCRBY', mk, 'deliveries', -1) end
releaseGate(m[1], id, now)
makeDue(id, now + delayMs)
wakeDue(now, delayMs)
return {'ok', 'requeued'}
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
if not leased(id, lease) then return {'ok', 'lost'} end
makeDue(id, nowMs())
wake()
return {'ok', 'released'}
`
);

/**
 * Heartbeat: renews every lease still held. ARGV: prefix, visibilityMs,
 * then `messageId, lease` pairs. Reply: `{ 'ok', lostId... }`.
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
  if leased(id, lease) then
    redis.call('ZADD', K.queueInflight(), 'XX', fmt(now + vt), id)
  else
    reply[#reply + 1] = id
  end
end
return reply
`
);
