import { randomUUID } from 'node:crypto';
import type { Redis } from 'ioredis';
import { UnknownWriteError } from './errors.js';
import { LUA_KEYS } from './lua/keys.js';
import {
  evalScript,
  type LuaScript,
  luaScript,
  type ScriptArg,
  unwrapReply,
  WRITE_TIMEOUT_MS,
  writeOnce,
} from './redis.js';

// One retry, both attempts together shorter than the receipt lifetime.
// The cutoff travels with the operation even if ioredis queues it offline.
const WINDOW_MS = 3 * WRITE_TIMEOUT_MS;
const CLOCK_SLACK_MS = 5_000;

type ReceiptScript = LuaScript & { readonly receipt: true };

/**
 * For writes with a small, replayable response. Keep the result even if a
 * consumer removes the message and its live step key before the producer
 * reconnects. The last argument is a single-use operation ID with a deadline.
 */
export function receiptScript(name: string, ...body: string[]): ReceiptScript {
  const script = luaScript(
    name,
    LUA_KEYS,
    `
K.init(ARGV[1])
local operation = table.remove(ARGV)
local deadline = tonumber(string.match(operation, '^(%d+):'))
local key = K.receipt(operation)
-- Hash each binary argument separately so chunk boundaries are significant.
-- Include the operation kind, and never retain the body or stream bytes.
local hashes = {}
for i = 1, #ARGV do hashes[i] = redis.sha1hex(ARGV[i]) end
local digest = redis.sha1hex('${name}' .. table.concat(hashes))
local saved = redis.call('GET', key)
if saved then
  if string.sub(saved, 1, #digest) ~= digest then
    return {'err', 'bad-request', 'Redis operation reused with different arguments'}
  end
  if #saved == #digest then return {'unknown'} end
  return cmsgpack.unpack(string.sub(saved, #digest + 1))
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if not deadline or now >= deadline or deadline - now > ${WINDOW_MS + CLOCK_SLACK_MS} then
  return {'unknown'}
end
-- A Lua error after a partial write does not roll it back. Reserve the
-- operation first so even a lost error reply cannot repeat that write.
redis.call('SET', key, digest, 'PXAT', deadline + ${CLOCK_SLACK_MS})
local function apply()
`,
    ...body,
    `
end
local result = apply()
redis.call('SET', key, digest .. cmsgpack.pack(result), 'KEEPTTL')
return result
`
  );
  return { ...script, receipt: true };
}

/** Only these two scripts have a receipt. A fresh SDK call gets a fresh ID. */
export async function writeWithReceipt(
  redis: Redis,
  script: ReceiptScript,
  args: readonly ScriptArg[]
): Promise<unknown[]> {
  const id = `${Date.now() + WINDOW_MS}:${randomUUID()}`;
  const argv = [...args, id];
  const send = () =>
    writeOnce(script.name, evalScript(redis, script, [], argv));
  let reply: unknown;
  try {
    reply = await send();
  } catch (error) {
    if (!(error instanceof UnknownWriteError)) throw error;
    try {
      reply = await send();
    } catch {
      // A rejected second command cannot disprove the first commit.
      throw error;
    }
  }
  if (Array.isArray(reply) && reply[0] === 'unknown') {
    throw new UnknownWriteError(script.name);
  }
  return unwrapReply(script, reply);
}
