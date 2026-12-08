/**
 * Rate limits (spec 10) in Lua: the `@workflow/world` algorithm ports and
 * the create script's `rate_created` / `rate_acquired` handlers.
 *
 * `LUA_RATE` stands on its own (no keys, no storage helpers), so
 * `test/rate-parity.test.ts` can load it alone and compare each port with
 * its JavaScript original. The ports are line for line; every constant they
 * use is an argument (`c`), read from `@workflow/world` in Node, never
 * restated here.
 *
 * Numbers: Lua numbers are doubles, as JavaScript's are, so the same
 * operations give the same results. Microsecond values are written with
 * `'%.0f'`, never `tostring` or `cjson` (14 significant digits).
 */
export const LUA_RATE = `
local R = {}

-- decideRateLimit. tatUs is nil for a key with none. Returns
-- { status = 'reserved', acquireAtUs, tatUs } or
-- { status = 'deadline_exceeded', wouldAcquireAtUs }.
function R.decide_rate_limit(tatUs, intervalUs, toleranceUs, nowUs, deadlineUs, maxSafeInteger)
  toleranceUs = toleranceUs or 0
  local acquireAtUs
  if tatUs == nil then
    acquireAtUs = nowUs
  else
    acquireAtUs = math.max(nowUs, tatUs - toleranceUs)
  end
  -- A slot at acquireAt leaves tat <= acquireAt + tolerance + interval.
  local deadline = math.min(deadlineUs, maxSafeInteger - intervalUs - toleranceUs)
  if acquireAtUs > deadline then
    return { status = 'deadline_exceeded', wouldAcquireAtUs = acquireAtUs }
  end
  local base = tatUs
  if base == nil then base = nowUs end
  return { status = 'reserved', acquireAtUs = acquireAtUs, tatUs = math.max(base, nowUs) + intervalUs }
end

-- rateGraceMs. c: graceFloorMs, gracePeriodShare, graceMaxMs, graceMaxDoubling.
function R.rate_grace_ms(periodMs, lateWakes, c)
  lateWakes = lateWakes or 0
  local first = math.min(math.max(c.graceFloorMs, periodMs * c.gracePeriodShare), c.graceMaxMs)
  return math.min(first * 2 ^ lateWakes, first * c.graceMaxDoubling)
end

-- rateLateAdmitMaxMs. c also carries maxLateWakes (RATE_MAX_LATE_WAKES).
function R.rate_late_admit_max_ms(periodMs, c)
  return R.rate_grace_ms(periodMs, c.maxLateWakes, c) + periodMs
end

-- decideRateWake, with the dates as epoch milliseconds.
function R.decide_rate_wake(acquireAtMs, nowMs, periodMs, lateWakes, expiresAtMs, c)
  local lateByMs = nowMs - acquireAtMs
  if lateByMs <= R.rate_grace_ms(periodMs, lateWakes, c) then return 'acquire' end
  if lateWakes < c.maxLateWakes or lateByMs > R.rate_late_admit_max_ms(periodMs, c) then
    return 'reserve_again'
  end
  if nowMs > expiresAtMs then return 'fail' end
  return 'acquire_late'
end

-- Date.prototype.toISOString for epoch milliseconds (days from civil, after
-- Howard Hinnant), for the TooEarlyError message.
function R.iso(ms)
  local s = math.floor(ms / 1000)
  local milli = ms - s * 1000
  local days = math.floor(s / 86400)
  local sod = s - days * 86400
  local z = days + 719468
  local era = math.floor(z / 146097)
  local doe = z - era * 146097
  local yoe = math.floor((doe - math.floor(doe / 1460) + math.floor(doe / 36524) - math.floor(doe / 146096)) / 365)
  local y = yoe + era * 400
  local doy = doe - (365 * yoe + math.floor(yoe / 4) - math.floor(yoe / 100))
  local mp = math.floor((5 * doy + 2) / 153)
  local d = doy - math.floor((153 * mp + 2) / 5) + 1
  local m = mp < 10 and mp + 3 or mp - 9
  if m <= 2 then y = y + 1 end
  return string.format('%04d-%02d-%02dT%02d:%02d:%02d.%03dZ', y, m, d,
    math.floor(sod / 3600), math.floor((sod % 3600) / 60), sod % 60, milli)
end

-- A committed rate event's eventData fields, in the order rule 28 lists
-- them. Every number among them is an integer.
R.FIELDS = {
  'key', 'limit', 'periodMs', 'burst', 'expiresAt', 'lateWakes', 'acquireAt',
  'reason', 'creatorMessageId', 'createdSlot',
}

-- A flat table as a JSON object, numbers as exact digits (cjson keeps 14
-- significant digits; a limit or burst may have 16).
function R.encode(t, order)
  local parts = {}
  for _, name in ipairs(order) do
    local v = t[name]
    if v ~= nil then
      local encoded
      if type(v) == 'number' then encoded = string.format('%.0f', v) else encoded = cjson.encode(v) end
      parts[#parts + 1] = cjson.encode(name) .. ':' .. encoded
    end
  end
  return '{' .. table.concat(parts, ',') .. '}'
end
`;

/**
 * The `rate_created` and `rate_acquired` handlers. Not a standalone chunk:
 * `lua/events.ts` splices it into the create script's body after its
 * helpers, so it uses that body's locals (`req`, `runId`, `cid`, `at`,
 * `now`, `H`, `append`, `err`, `conflict`, `no_run`, `present`, `num`).
 *
 * `req.rate` (built by `storage/rate.ts`) carries the request's verdict
 * (`invalid`), the call, and the constants (`c`). Every check comes before
 * the first write; the writes (the key's `tat`, then the event) are last.
 */
export const LUA_RATE_HANDLERS = `
local RATE = req.rate or {}
local RC = RATE.c or {}

-- Rule 25, after the fence: run missing, terminal, below spec 10, not in-band.
local function rate_run_refusal(run)
  if run == nil then return no_run() end
  if S.TERMINAL_RUN[run.status] then
    if req.type == 'rate_acquired' then
      return conflict('Cannot acquire a rate limit slot on run in terminal state "' .. run.status .. '"')
    end
    return conflict('Cannot create new entities on run in terminal state "' .. run.status .. '"')
  end
  if run.specVersion < RC.minSpec then
    return err('bad-request', req.type .. ' can only be written to a run stamped at spec version ' ..
      num(RC.minSpec) .. ' or later')
  end
  if not req.inBand then
    return err('bad-request', req.type .. " is written only by the run's orchestrator (in-band)")
  end
  return nil
end

-- Rule 27: decides one reservation of call on its key. Reads only; returns
-- what to commit (type, eventData, the key's new tat when reserved).
local function rate_reserve(call, lateWakes)
  local nowUs = now * 1000
  -- Capped at 30 days, and recorded capped.
  local expiresAt = math.min(call.expiresAtMs, now + RC.maxWaitMs)
  local stored = redis.call('GET', K.rate(call.key))
  local d = R.decide_rate_limit(stored and tonumber(stored) or nil, call.intervalUs,
    call.toleranceUs, nowUs, expiresAt * 1000, RC.maxSafeInteger)
  local x = { key = call.key, limit = call.limit, periodMs = call.periodMs, burst = call.burst,
    expiresAt = expiresAt }
  if lateWakes > 0 then x.lateWakes = lateWakes end
  if d.status == 'deadline_exceeded' then
    x.reason = 'max_wait'
    x.acquireAt = math.ceil(d.wouldAcquireAtUs / 1000)
    return { type = 'rate_failed', x = x }
  end
  local commit = { tatUs = d.tatUs, key = call.key, x = x }
  if d.acquireAtUs <= nowUs then
    -- Never after the event's own createdAt: rounded down, and capped.
    x.acquireAt = math.min(math.floor(d.acquireAtUs / 1000), at)
    commit.type = 'rate_acquired'
  else
    -- Rounded up, so the run never wakes before its slot.
    x.acquireAt = math.ceil(d.acquireAtUs / 1000)
    x.creatorMessageId = call.creatorMessageId
    commit.type = 'rate_created'
    commit.rate = { intervalUs = call.intervalUs, toleranceUs = call.toleranceUs }
  end
  return commit
end

-- The writes, after every check: the key's tat (when reserved), then the
-- committed event in place of the request. Its meta is built here so every
-- number keeps its digits; a rate_created also records its interval and
-- tolerance (outside x, never exposed) for a later reserve-again.
local function rate_commit(commit)
  if commit.tatUs ~= nil then
    -- Expiry is garbage collection only: an elapsed tat decides as none.
    -- Relative (PX, from the World clock's now), so a Redis clock that
    -- disagrees with the World clock cannot expire a tat still ahead.
    redis.call('SET', K.rate(commit.key), num(commit.tatUs),
      'PX', num(math.ceil(commit.tatUs / 1000) - now + RC.keyTtlMs))
  end
  local meta = '{"type":' .. cjson.encode(commit.type) ..
    ',"correlationId":' .. cjson.encode(cid) ..
    ',"createdAt":' .. num(at) ..
    ',"specVersion":' .. num(req.specVersion) ..
    ',"x":' .. R.encode(commit.x, R.FIELDS)
  if commit.rate ~= nil then
    meta = meta .. ',"rate":{"intervalUs":"' .. num(commit.rate.intervalUs) ..
      '","toleranceUs":"' .. num(commit.rate.toleranceUs) .. '"}'
  end
  local slot, metaJson = append(commit.type, cid, nil, nil, meta .. '}')
  return { slot = slot, meta = metaJson, allocated = 1 }
end

H.rate_created = function(run)
  local refusal = rate_run_refusal(run)
  if refusal then return nil, refusal end
  -- One call is one rate_created request: a second for the same id would
  -- reserve another slot for a call already decided (rule 26).
  if present(cid) and redis.call('EXISTS', K.correlation(runId, cid)) == 1 then
    return nil, conflict('Rate limit call "' .. cid .. '" already exists')
  end
  if present(RATE.invalid) then return nil, err('bad-request', RATE.invalid) end
  return rate_commit(rate_reserve(RATE.call, 0))
end

H.rate_acquired = function(run)
  local refusal = rate_run_refusal(run)
  if refusal then return nil, refusal end
  if present(RATE.invalid) then return nil, err('bad-request', RATE.invalid) end
  -- Rule 29: the named log slot holds this call's rate_created ...
  local createdSlot = RATE.createdSlot
  local stored = redis.call('HGET', K.events(runId), num(createdSlot))
  local created = stored and cjson.decode(stored) or nil
  if created == nil or created.type ~= 'rate_created' or created.correlationId ~= cid or
      type(created.x) ~= 'table' or created.x.acquireAt == nil then
    return nil, conflict('Slot ' .. num(createdSlot) .. ' does not hold the rate_created of ' .. cid)
  end
  -- ... and nothing of the call's came after it (acquired, failed, or
  -- reserved again).
  local last = tonumber(redis.call('LINDEX', K.correlation(runId, cid), -1))
  if last ~= nil and last > createdSlot then
    return nil, conflict(cid .. ' was already acquired')
  end
  local rec = created.x
  if now < rec.acquireAt then
    return nil, err('too-early', 'Cannot acquire ' .. cid .. ' before ' .. R.iso(rec.acquireAt),
      { retryAfter = math.ceil((rec.acquireAt - now) / 1000) })
  end
  local lateWakes = rec.lateWakes or 0
  local wake = R.decide_rate_wake(rec.acquireAt, now, rec.periodMs, lateWakes, rec.expiresAt, RC)
  if wake == 'reserve_again' then
    -- Woken past its grace: reserved again from what the call recorded,
    -- with one more late wake (rule 30).
    return rate_commit(rate_reserve({
      key = rec.key, limit = rec.limit, periodMs = rec.periodMs, burst = rec.burst,
      expiresAtMs = rec.expiresAt, creatorMessageId = rec.creatorMessageId,
      intervalUs = tonumber(created.rate.intervalUs), toleranceUs = tonumber(created.rate.toleranceUs),
    }, math.min(lateWakes + 1, RC.maxLateWakes)))
  end
  local x = { key = rec.key, limit = rec.limit, periodMs = rec.periodMs, burst = rec.burst,
    expiresAt = rec.expiresAt, acquireAt = rec.acquireAt }
  if wake == 'fail' then
    -- Late past its largest grace and past its own deadline.
    if lateWakes > 0 then x.lateWakes = lateWakes end
    x.reason = 'max_wait'
    return rate_commit({ type = 'rate_failed', x = x })
  end
  x.createdSlot = createdSlot
  return rate_commit({ type = 'rate_acquired', x = x })
end
`;
