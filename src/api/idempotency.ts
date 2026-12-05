import { createHash } from 'crypto';
import type Redis from 'ioredis';

export type Outcome =
  | { kind: 'fresh' | 'replay'; status: number; body: unknown }
  | { kind: 'in_flight' }
  | { kind: 'mismatch' };

const PENDING = 'pending';

/**
 * Runs `handler` at most once per idempotency key.
 * Redis SET NX is the lock; the stored response is replayed for retries.
 * Postgres has a UNIQUE(idempotency_key) as the real guarantee if Redis loses data.
 */
export async function withIdempotency(
  redis: Redis,
  key: string,
  payload: unknown,
  ttlSec: number,
  handler: () => Promise<{ status: number; body: unknown }>,
): Promise<Outcome> {
  const redisKey = `idem:${key}`;
  const hash = createHash('sha256').update(JSON.stringify(payload)).digest('hex');

  const claimed = await redis.set(redisKey, PENDING, 'EX', ttlSec, 'NX');
  if (!claimed) {
    const existing = await redis.get(redisKey);
    if (existing === null || existing === PENDING) return { kind: 'in_flight' };
    const stored = JSON.parse(existing);
    if (stored.hash !== hash) return { kind: 'mismatch' };
    return { kind: 'replay', status: stored.status, body: stored.body };
  }

  try {
    const res = await handler();
    await redis.set(redisKey, JSON.stringify({ hash, ...res }), 'EX', ttlSec);
    return { kind: 'fresh', ...res };
  } catch (err) {
    await redis.del(redisKey); // let the client retry
    throw err;
  }
}
