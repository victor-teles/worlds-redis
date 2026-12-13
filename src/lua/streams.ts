import { receiptScript } from '../operations.js';
import { luaScript } from '../redis.js';
import { LUA_KEYS } from './keys.js';

/**
 * Appends chunks to a stream and/or closes it, in one atomic step.
 *
 * ARGV: prefix, name, runId, close ('1' or '0'), chunk...
 *
 * The streamer coalesces queued writes into one call, so ARGV may carry the
 * chunks of many writes, in call order.
 *
 * A stream that is closed takes nothing more: its chunk list is final, so a
 * reader that sees `done` with the list can trust the list is complete.
 *
 * The run registration (`runId` in the meta hash, the name in the run's
 * stream set) is written only when the run id differs from the stored one,
 * normally on the stream's first write, not on every chunk.
 *
 * Wakes go to the stream's own channel, so only processes reading this
 * stream hear them.
 *
 * Reply: `{ 'ok', 1 }` when something was written, `{ 'ok', 0 }` when the
 * stream was already closed.
 */
export const STREAM_APPEND = receiptScript(
  'stream-append',
  `
local name = ARGV[2]
local runId = ARGV[3]
local closing = ARGV[4] == '1'
local meta = K.streamMeta(name)
local state = redis.call('HMGET', meta, 'done', 'runId')
if state[1] == '1' then
  return { 'ok', 0 }
end
local chunks = K.streamChunks(name)
local i = 5
-- RPUSH in groups: unpack() of a very long ARGV overflows the Lua stack.
while i <= #ARGV do
  local last = math.min(i + 999, #ARGV)
  redis.call('RPUSH', chunks, unpack(ARGV, i, last))
  i = last + 1
end
local registering = state[2] ~= runId
if registering and closing then
  redis.call('HSET', meta, 'runId', runId, 'done', '1')
elseif registering then
  redis.call('HSET', meta, 'runId', runId)
elseif closing then
  redis.call('HSET', meta, 'done', '1')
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
 * ARGV: prefix, name, start, count, maxBytes (optional; 0 = no limit)
 *
 * With `maxBytes`, the reply stops after the first chunk that brings its
 * total to `maxBytes` or more (at least one chunk), so a reader of large
 * chunks holds a bounded batch.
 *
 * Reply: `{ 'ok', done (0|1), length, chunk... }`. Because a closed stream
 * takes no more chunks, `done = 1` and `start + #chunks >= length` mean the
 * reader has reached the end.
 */
export const STREAM_READ = luaScript(
  'stream-read',
  LUA_KEYS,
  `
K.init(ARGV[1])
local name = ARGV[2]
local start = tonumber(ARGV[3])
local count = tonumber(ARGV[4])
local maxBytes = tonumber(ARGV[5] or '0')
local key = K.streamChunks(name)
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
`
);
