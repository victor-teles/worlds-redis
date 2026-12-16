/**
 * The `events.createBatch` script: one call per batch, so the fence, every
 * check and every item's writes run in one script, and a batch costs one
 * round trip.
 *
 * ARGV[1] is the key prefix, ARGV[2] the batch as JSON (built by
 * `storage/event-request.ts`, `batchScriptArgs`): `{ runId, now, inBand,
 * fenced, expectedSeqInBand, items }`, each item the request its single
 * create would send (`createScriptArgs`) plus `base`, where its blobs start:
 * its blob `i` is ARGV[2 + base + i].
 *
 * Each item runs the handler a single create of it runs (`EVENT_HANDLERS`
 * in `lua/events.ts`): the script points the handlers' request locals
 * (`req`, `B`, `T`, `cid`, `at`, `blobNames`, `joins`) at the item, then
 * calls it. Only step and wait handlers are defined; Node refuses a batch
 * holding any other event before it reaches Redis.
 *
 * Checks that refuse the batch whole, all before the first write (a script
 * error does not roll back earlier writes):
 *
 * 1. The fence, once for the whole batch: a stale writer touches nothing
 *    and hears 412, never a refusal about state (rule 8).
 * 2. The run: missing, of a newer spec, or of a spec without slot identity
 *    (a legacy run keeps single writes, as the SDK only batches from spec
 *    6 on).
 * 3. The batch's shape: on a run below spec 9 each entity appears once,
 *    except a `step_created` followed by the `step_started` of the same step
 *    (the born-running pair).
 *
 * Then the items, in order. A handler refuses from its checks, before its
 * own first write, so a refused item writes nothing. An item behind a
 * refused item with the same `correlationId` is refused too (409
 * `batch-earlier-item-failed`), so a step's outcome never commits behind its
 * refused creation. A committed item appends at the run's next slot, so the
 * committed items hold consecutive slots in request order; a refused item
 * allocates nothing. `seqInBand` moves once, by what the items allocated.
 *
 * Reply: `{ 'ok', seqBefore, { item, ... } }`, each item its single
 * create's reply (`{ 'ok', slot, ... }` or `{ 'err', code, message,
 * extras }`), echo indices counted over the item's own blobs.
 */
import { EVENT_HANDLERS } from './events.js';
import { LUA_STORAGE, luaKeysFor } from './storage.js';

const BATCH_SETUP = `
K.init(ARGV[1])
local batch = cjson.decode(ARGV[2])
local items = batch.items
local runId = batch.runId
local now = batch.now
local RUN = K.run(runId)
local CREATED = K.created(runId)
-- The run's payloads expired: nothing is stored.
local PURGED = false
local DEFINE = { step = true, wait = true }
-- The item being decided, as the handlers read it (see load_item).
local req, blobNames, B, joins = {}, {}, {}, nil
local T, cid, at = nil, nil, nil
`;

const BATCH_MAIN = `
-- ------------------------------------------------------------------ main

local function load_item(item)
  req = item
  blobNames = item.blobs
  B = {}
  for i = 1, #blobNames do B[blobNames[i]] = ARGV[2 + item.base + i] end
  joins = item.joins
  if joins ~= nil then
    for _, join in ipairs(joins) do
      local parts = {}
      for i = 2, #join do parts[i - 1] = B[join[i]] end
      B[join[1]] = table.concat(parts)
    end
  end
  T = item.type
  cid = item.correlationId
  at = item.createdAt
end

local f = redis.call('HMGET', RUN, unpack(RUN_FIELDS))
-- 1. The fence.
if batch.fenced then
  local stale = fence_refusal(f[5], f[6], batch.expectedSeqInBand)
  if stale ~= nil then return stale end
end
-- 2. The run.
local run, unsupported = run_of(f)
if unsupported ~= nil then return unsupported end
if run == nil then return no_run() end
if run.specVersion < C.slotIdentitySpec then
  return err('bad-request', 'Workflow run "' .. runId .. '" is of spec ' .. run.specVersion ..
    ', which predates slot identity: write its events with events.create', { code = 'batch-run-spec-unsupported' })
end
-- 3. The shape.
local firstAt = {}
for i, item in ipairs(items) do
  if H[item.type] == nil then
    return err('bad-request', item.type .. ' is not accepted in an event batch; write it with events.create',
      { code = 'batch-event-unsupported' })
  end
  local id = item.correlationId
  if run.specVersion < C.singleOrchestrator and id ~= nil then
    local seen = firstAt[id]
    if seen == nil then
      firstAt[id] = i
    elseif not (seen == i - 1 and items[seen].type == 'step_created' and item.type == 'step_started') then
      return err('bad-request', 'An event batch on a run below spec ' .. C.singleOrchestrator ..
        ' writes each entity once, except a step_created followed by the step_started of the same step; "' ..
        id .. '" appears again at item ' .. i, { code = 'batch-entity-repeated' })
    end
  end
end

-- The items, in order.
local seqBefore = tonumber(f[5]) or 0
local results = {}
local refused = {}
local allocated = 0
for i, item in ipairs(items) do
  load_item(item)
  if cid ~= nil and refused[cid] then
    results[i] = err('world-error', 'Not written: an earlier event of "' .. cid .. '" in this batch was refused',
      { status = 409, code = 'batch-earlier-item-failed' })
  else
    local outcome, refusal = H[T](run)
    if refusal ~= nil then
      results[i] = refusal
      if cid ~= nil then refused[cid] = true end
    else
      allocated = allocated + outcome.allocated
      after_commit(run, outcome)
      results[i] = reply_of(outcome, item.base)
    end
  end
end

if batch.inBand and allocated > 0 then
  redis.call('HINCRBY', RUN, 'seqInBand', allocated)
end
return { 'ok', seqBefore, results }
`;

const BATCH_BODY = BATCH_SETUP + EVENT_HANDLERS + BATCH_MAIN;

export const CREATE_EVENT_BATCH_SOURCE = [
  luaKeysFor(LUA_STORAGE, BATCH_BODY),
  LUA_STORAGE,
  BATCH_BODY,
] as const;
