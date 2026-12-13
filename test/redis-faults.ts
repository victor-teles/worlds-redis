import type { Redis } from 'ioredis';
import { until } from './queue-helpers.js';

/**
 * Pause only the sender's replies. The observer must see the commit before
 * we cut the socket. In the pre-send case hold the bytes in the local socket
 * instead, until the command is queued but cannot yet have reached Redis.
 * The caller issues the operation exactly once in both cases.
 */
export async function disconnectDuring<T>(
  client: Redis,
  send: () => Promise<T>,
  committed: (() => Promise<boolean>) | 'before-send'
): Promise<T> {
  await client.ping();
  const socket = client.stream;
  if (committed === 'before-send') socket.cork();
  else socket.pause();
  const answer = send();
  // A command can fail while we're still waiting for the observer.
  answer.catch(() => {});
  try {
    await until(
      committed === 'before-send' ? () => socket.writableLength > 0 : committed,
      Boolean,
      5_000
    );
  } finally {
    socket.destroy();
  }
  return answer;
}
