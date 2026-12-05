import type Redis from 'ioredis';
import { withIdempotency } from './idempotency';

/** Just enough of Redis: SET with NX, GET, DEL. */
function fakeRedis() {
  const m = new Map<string, string>();
  return {
    m,
    async set(k: string, v: string, ...args: unknown[]) {
      if (args.includes('NX') && m.has(k)) return null;
      m.set(k, v);
      return 'OK';
    },
    async get(k: string) {
      return m.get(k) ?? null;
    },
    async del(k: string) {
      return m.delete(k) ? 1 : 0;
    },
  };
}

const ok = (body: unknown) => async () => ({ status: 201, body });

describe('withIdempotency', () => {
  it('runs the handler once and replays the stored response', async () => {
    const r = fakeRedis() as unknown as Redis;
    const handler = jest.fn(ok({ id: 1 }));
    const first = await withIdempotency(r, 'k1', { a: 1 }, 60, handler);
    const second = await withIdempotency(r, 'k1', { a: 1 }, 60, handler);
    expect(first).toEqual({ kind: 'fresh', status: 201, body: { id: 1 } });
    expect(second).toEqual({ kind: 'replay', status: 201, body: { id: 1 } });
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('rejects the same key with a different body', async () => {
    const r = fakeRedis() as unknown as Redis;
    await withIdempotency(r, 'k1', { a: 1 }, 60, ok({}));
    expect(await withIdempotency(r, 'k1', { a: 2 }, 60, ok({}))).toEqual({ kind: 'mismatch' });
  });

  it('reports in-flight while the first request is still running', async () => {
    const r = fakeRedis() as unknown as Redis;
    let finish!: () => void;
    const slow = withIdempotency(r, 'k1', {}, 60, () => new Promise((res) => (finish = () => res({ status: 201, body: {} }))));
    expect(await withIdempotency(r, 'k1', {}, 60, ok({}))).toEqual({ kind: 'in_flight' });
    finish();
    await slow;
  });

  it('releases the key when the handler throws so the client can retry', async () => {
    const fake = fakeRedis();
    const r = fake as unknown as Redis;
    await expect(withIdempotency(r, 'k1', {}, 60, async () => { throw new Error('db down'); })).rejects.toThrow('db down');
    expect(fake.m.has('idem:k1')).toBe(false);
    expect((await withIdempotency(r, 'k1', {}, 60, ok({ id: 2 }))).kind).toBe('fresh');
  });
});
