import { PermanentError, runWithRetry } from './retry';

const noWait = async () => {};
const opts = { maxAttempts: 3, baseDelayMs: 100 };

describe('runWithRetry', () => {
  it('retries transient errors and succeeds', async () => {
    let calls = 0;
    const res = await runWithRetry(async () => { if (++calls < 3) throw new Error('timeout'); }, opts, noWait);
    expect(res).toEqual({ ok: true, attempts: 3 });
  });

  it('gives up after maxAttempts', async () => {
    const res = await runWithRetry(async () => { throw new Error('timeout'); }, opts, noWait);
    expect(res).toEqual({ ok: false, attempts: 3, error: 'timeout' });
  });

  it('does not retry permanent errors', async () => {
    const fn = jest.fn(async () => { throw new PermanentError('rejected'); });
    const res = await runWithRetry(fn, opts, noWait);
    expect(res).toEqual({ ok: false, attempts: 1, error: 'rejected' });
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('backs off exponentially', async () => {
    const waits: number[] = [];
    await runWithRetry(async () => { throw new Error('x'); }, opts, async (ms) => { waits.push(ms); });
    expect(waits).toHaveLength(2);
    expect(waits[0]).toBeGreaterThanOrEqual(50);
    expect(waits[0]).toBeLessThan(150);
    expect(waits[1]).toBeGreaterThanOrEqual(100);
    expect(waits[1]).toBeLessThan(300);
  });
});
