import { receiptScript } from '../operations.js';
import { luaScript } from '../redis.js';
import { LUA_KEYS } from './keys.js';
import { LUA_RUN_EXPIRED } from './storage.js';

/**
 * Stream ownership, read from the meta hash before any write.
 *
 * Meta fields (all optional; a stream written before ownership existed has
 * only `done` and `runId`):
 *
 * - `done`: '1' once closed.
 * - `runId`: the last run id registered for the name (pre-ownership field,
 *   still kept: it skips re-registering on every chunk).
 * - `access`: 'exclusive' while every write and close came from `owner`;
 *   'shared' once a second run id wrote (permanent). Any other value is
 *   reserved for a later format: this code refuses to write or read it.
 * - `owner`: the run id of the first write or close (kept after 'shared').
 * - `len`: the chunk count after the owner's last append. An append this
 *   code did not make (an older writer) leaves `len` behind the list, so the
 *   name stops reading as exclusive.
 * - `pinned`: '1' once a checked read or checked write proved `owner`:
 *   writes from any other run id are refused, so the name never turns shared.
 *
 * `stream_ownership(name)` classifies a name as:
 *
 * - 'absent': nothing stored (no meta, no chunks). The first write decides.
 * - 'exclusive': `access` is exclusive, `runId` and `len` still agree.
 * - 'shared': marked shared, or marked exclusive but contradicted (another
 *   run id or an unrecorded append), which is treated the same.
 * - 'unknown': data from before ownership existed; it may hold anything.
 * - 'unsupported': a marker from a newer format.
 *
 * Retention (`lua/retention.ts`) builds on this function: only 'exclusive'
 * proves an owner, and deleting by owner calls it in the same script as the
 * delete.
 */
export const STREAM_OWNERSHIP_LUA = `
local function stream_ownership(name)
  local meta = K.streamMeta(name)
  local chunks = K.streamChunks(name)
  local s = redis.call('HMGET', meta, 'done', 'runId', 'access', 'owner', 'pinned', 'len')
  local o = {
    meta = meta, chunks = chunks,
    done = s[1] == '1', runId = s[2], owner = s[4] or nil,
    pinned = s[5] == '1', length = redis.call('LLEN', chunks),
  }
  local access = s[3]
  if not access then
    if s[1] or s[2] or o.length > 0 then o.state = 'unknown' else o.state = 'absent' end
  elseif access == 'exclusive' then
    if o.owner and s[2] == o.owner and tonumber(s[6]) == o.length then
      o.state = 'exclusive'
    else
      o.state = 'shared'
      o.disputed = true
    end
  elseif access == 'shared' then
    o.state = 'shared'
  else
    o.state = 'unsupported'
  end
  return o
end
`;

/**
 * Appends chunks to a stream and/or closes it, in one atomic step.
 *
 * ARGV: prefix, name, runId, flags, chunk...
 *
 * `flags` is '0' or '1' (close) for a raw write, and 'c0' or 'c1' for a
 * checked write, so the argument layout is the same as before ownership.
 *
 * The streamer coalesces queued writes of one run id and one mode into one
 * call, so ARGV may carry the chunks of many writes, in call order.
 *
 * A stream that is closed takes nothing more: its chunk list is final, so a
 * reader that sees `done` with the list can trust the list is complete.
 *
 * Ownership is checked before anything is written:
 *
 * - A pinned name refuses every other run id (raw or checked), closed or not.
 * - A checked write needs an absent name or the run's own exclusive name; it
 *   pins the name.
 * - A raw write (the SDK's global-name contract) is accepted otherwise. On an
 *   absent name it records the writer as exclusive owner; from another run id
 *   it marks the name shared for good. Unknown names stay unknown.
 *
 * The run registration (`runId` in the meta hash, the name in the run's
 * stream set) is written only when the run id differs from the stored one,
 * normally on the stream's first write, not on every chunk.
 *
 * Wakes go to the stream's own channel, so only processes reading this
 * stream hear them.
 *
 * Retention: a write from a run whose payloads expired is dropped (`{ 'ok',
 * 0 }`, as for a closed stream), so a late step cannot write them again. A
 * zero-retention run (`retention` = '0' on its run) writes only to an absent
 * name or one it owns exclusively, and pins it, so no other run id can turn
 * its bytes into shared bytes that deletion by owner would have to keep.
 *
 * Reply: `{ 'ok', 1 }` when something was written, `{ 'ok', 0 }` when the
 * stream was already closed; a refusal is a `STREAM_OWNERSHIP_CONFLICT` (409)
 * and changes nothing.
 */
export const STREAM_APPEND = receiptScript(
  'stream-append',
  LUA_RUN_EXPIRED,
  STREAM_OWNERSHIP_LUA,
  `
local name = ARGV[2]
local runId = ARGV[3]
local closing = string.sub(ARGV[4], -1) == '1'
local checked = string.sub(ARGV[4], 1, 1) == 'c'
-- A run whose payloads expired writes nothing more.
if run_expired(runId) then return { 'ok', 0 } end
local zero = redis.call('HGET', K.run(runId), 'retention') == '0'
-- Writes that need (and keep) an exclusive owner.
local pin = checked or zero
local o = stream_ownership(name)
local function refuse(reason)
  return { 'err', 'world-error', 'Stream belongs to another run',
    cjson.encode({ status = 409, code = 'STREAM_OWNERSHIP_CONFLICT', reason = reason }) }
end
if o.state == 'unsupported' then return refuse('unsupported') end
if o.pinned and o.owner ~= runId then return refuse('pinned') end
if pin and not (o.state == 'absent' or (o.state == 'exclusive' and o.owner == runId)) then
  return refuse(zero and not checked and 'retention' or o.state)
end
if o.done then
  return { 'ok', 0 }
end
local length = o.length
local i = 5
-- RPUSH in groups: unpack() of a very long ARGV overflows the Lua stack.
while i <= #ARGV do
  local last = math.min(i + 999, #ARGV)
  length = redis.call('RPUSH', o.chunks, unpack(ARGV, i, last))
  i = last + 1
end
local fields = {}
local function set(field, value)
  fields[#fields + 1] = field
  fields[#fields + 1] = value
end
if o.state == 'absent' then
  set('access', 'exclusive')
  set('owner', runId)
  set('len', length)
  if pin then set('pinned', '1') end
elseif o.state == 'exclusive' and o.owner == runId then
  if length ~= o.length then set('len', length) end
  if pin and not o.pinned then set('pinned', '1') end
elseif o.state == 'exclusive' or o.disputed then
  set('access', 'shared')
end
local registering = o.runId ~= runId
if registering then set('runId', runId) end
if closing then set('done', '1') end
if #fields > 0 then
  redis.call('HSET', o.meta, unpack(fields))
end
if registering then
  redis.call('SADD', K.runStreams(runId), name)
end
redis.call('PUBLISH', K.wakeStreamChannel(name), name)
return { 'ok', 1 }
`
);

/**
 * Reads a stream's state and up to `count` chunks from `start` (0-based), in
 * one atomic step.
 *
 * ARGV: prefix, name, start, count, maxBytes (optional; 0 = no limit),
 * reader (optional: the run id the SDK passed)
 *
 * With `maxBytes`, the reply stops after the first chunk that brings its
 * total to `maxBytes` or more (at least one chunk), so a reader of large
 * chunks holds a bounded batch.
 *
 * Reply: `{ 'ok', done (0|1), length, chunk... }`. Because a closed stream
 * takes no more chunks, `done = 1` and `start + #chunks >= length` mean the
 * reader has reached the end.
 *
 * Retention: a name whose recorded owner's payloads expired, or (for the
 * raw read, which also passes the reader's run id) a name the expired
 * reader wrote or that no other run is recorded to own, reads as a closed
 * empty stream (`{ 'ok', 1, 0 }`) before its cleanup deletes the chunks.
 */
const EXPIRED_VIEW = `
local function expired_view(name, reader)
  local owner = redis.call('HGET', K.streamMeta(name), 'owner')
  if owner and run_expired(owner) then return true end
  if reader == nil or reader == '' or not run_expired(reader) then return false end
  return not owner or owner == reader or
    redis.call('SISMEMBER', K.runStreams(reader), name) == 1
end
`;

const READ_BODY = `
local key = K.streamChunks(name)
-- A live reader must not put a protected stream's future chunks into
-- its local queue. Read the next chunk on demand, rechecking expiry.
-- Explicit getChunks pages are one request and keep their page size.
-- A writer whose run is not created yet counts as protected: its creation
-- may still declare zero retention, after this batch was handed out.
if maxBytes > 0 then
  local writer = redis.call('HGET', K.streamMeta(name), 'owner')
  if writer then
    local policy = redis.call('HMGET', K.run(writer), 'status', 'retention', 'completedAt')
    if not policy[1] or policy[2] == '0' or policy[3] then
      count = math.min(1, count)
    end
  end
end
local done = 0
if redis.call('HGET', K.streamMeta(name), 'done') == '1' then done = 1 end
local length = redis.call('LLEN', key)
local reply = { 'ok', done, length }
if count > 0 and start < length then
  local chunks = redis.call('LRANGE', key, start, start + count - 1)
  local bytes = 0
  for j = 1, #chunks do
    reply[#reply + 1] = chunks[j]
    bytes = bytes + #chunks[j]
    if maxBytes > 0 and bytes >= maxBytes then break end
  end
end
return reply
`;

export const STREAM_READ = luaScript(
  'stream-read',
  LUA_KEYS,
  LUA_RUN_EXPIRED,
  EXPIRED_VIEW,
  `
K.init(ARGV[1])
local name = ARGV[2]
local start = tonumber(ARGV[3])
local count = tonumber(ARGV[4])
local maxBytes = tonumber(ARGV[5] or '0')
if expired_view(name, ARGV[6]) then return { 'ok', 1, 0 } end
`,
  READ_BODY
);

/**
 * `STREAM_READ` for one authorized run: the ownership check, the pin and the
 * read are one atomic step, so no byte is returned unless `owner` is the
 * name's proven exclusive owner at that instant, and no other run id can
 * write to the name afterwards.
 *
 * ARGV: prefix, name, owner, start, count, maxBytes
 *
 * An absent name reads as an empty open stream and pins nothing: a waiting
 * reader re-runs this check on every wake, and the first writer decides.
 * Any other state is refused with `STREAM_ACCESS_DENIED` (403).
 */
export const STREAM_READ_CHECKED = luaScript(
  'stream-read-checked',
  LUA_KEYS,
  LUA_RUN_EXPIRED,
  EXPIRED_VIEW,
  STREAM_OWNERSHIP_LUA,
  `
K.init(ARGV[1])
local name = ARGV[2]
local owner = ARGV[3]
local start = tonumber(ARGV[4])
local count = tonumber(ARGV[5])
local maxBytes = tonumber(ARGV[6] or '0')
-- An expired run's stream, or one whose owner expired: closed and empty.
if expired_view(name, owner) then return { 'ok', 1, 0 } end
local o = stream_ownership(name)
if o.state == 'absent' then return { 'ok', 0, 0 } end
if o.state ~= 'exclusive' or o.owner ~= owner then
  local reason = o.state
  if o.state == 'exclusive' then reason = 'owner' end
  return { 'err', 'world-error', 'Stream access denied',
    cjson.encode({ status = 403, code = 'STREAM_ACCESS_DENIED', reason = reason }) }
end
if not o.pinned then redis.call('HSET', o.meta, 'pinned', '1') end
`,
  READ_BODY
);

/**
 * The names registered under `runId` that start with `base` (its canonical
 * user stream name) and that `runId` exclusively owns, in one atomic step.
 * Node then keeps only exact canonical names. Pins nothing: no bytes.
 *
 * ARGV: prefix, runId, base
 *
 * Reply: `{ 'ok', name... }`.
 */
export const STREAM_LIST_CHECKED = luaScript(
  'stream-list-checked',
  LUA_KEYS,
  STREAM_OWNERSHIP_LUA,
  `
K.init(ARGV[1])
local runId = ARGV[2]
local base = ARGV[3]
local reply = { 'ok' }
for _, name in ipairs(redis.call('SMEMBERS', K.runStreams(runId))) do
  if name == base or string.sub(name, 1, #base + 1) == base .. '_' then
    local o = stream_ownership(name)
    if o.state == 'exclusive' and o.owner == runId then
      reply[#reply + 1] = name
    end
  end
end
return reply
`
);

/**
 * One name's ownership, for operators and cleanup. Read-only.
 *
 * ARGV: prefix, name
 *
 * Reply: `{ 'ok', state, owner or '', pinned (0|1) }`.
 */
export const STREAM_OWNERSHIP = luaScript(
  'stream-ownership',
  LUA_KEYS,
  STREAM_OWNERSHIP_LUA,
  `
K.init(ARGV[1])
local o = stream_ownership(ARGV[2])
local pinned = 0
if o.pinned then pinned = 1 end
return { 'ok', o.state, o.owner or '', pinned }
`
);
