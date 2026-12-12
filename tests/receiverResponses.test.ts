import { describe, expect, it } from 'vitest';
import { processOnce, type FetchLike } from '../src/deliveryWorker.js';
import { OutboxStore } from '../src/outbox.js';
import { DEFAULT_BACKOFF_CAP_MS, exponentialBackoffMs } from '../src/backoff.js';

const NOW = 5_000_000;

function storeWithOne(): OutboxStore {
  const store = new OutboxStore();
  store.enqueue({ targetUrl: 'https://example.com/hook', body: '{"n":1}' }, NOW);
  return store;
}

function onlyId(store: OutboxStore): string {
  return (store as unknown as { messages: Map<string, unknown> }).messages.keys().next().value as string;
}

describe('receiver that hangs', () => {
  it('gives up before the lease ends, so no second worker can send a duplicate', async () => {
    const store = storeWithOne();
    // Never resolves and ignores any abort signal.
    const fetch: FetchLike = () => new Promise(() => {});

    const started = Date.now();
    const result = await processOnce({ store, workerId: 'w1', leaseMs: 400, fetch, now: NOW });
    const took = Date.now() - started;

    expect(result.outcome).toBe('retry');
    expect(took).toBeLessThan(400);
    expect(store.get(onlyId(store))?.lastError).toMatch(/timeout/i);
  });

  it('passes an abort signal so a real fetch can cancel the request', async () => {
    const store = storeWithOne();
    let signal: AbortSignal | undefined;
    const fetch: FetchLike = (_url, init) => {
      signal = init?.signal;
      return new Promise(() => {});
    };

    await processOnce({ store, workerId: 'w1', leaseMs: 200, fetch, now: NOW });

    expect(signal).toBeDefined();
    expect(signal?.aborted).toBe(true);
  });
});

describe('receiver answers 4xx', () => {
  it.each([400, 401, 404, 410, 422])('%i is permanent: dead-lettered on the first attempt', async (status) => {
    const store = storeWithOne();
    const fetch: FetchLike = async () => ({ ok: false, status });

    const result = await processOnce({ store, workerId: 'w1', leaseMs: 30_000, fetch, now: NOW });

    expect(result).toMatchObject({ outcome: 'dead', attempt: 1 });
    expect(store.listDeadLetters()).toHaveLength(1);
  });

  it.each([408, 429])('%i is temporary: retried', async (status) => {
    const store = storeWithOne();
    const fetch: FetchLike = async () => ({ ok: false, status });

    const result = await processOnce({ store, workerId: 'w1', leaseMs: 30_000, fetch, now: NOW });

    expect(result.outcome).toBe('retry');
  });
});

describe('Retry-After', () => {
  it('waits as long as the receiver asks on 429 when that is longer than its own backoff', async () => {
    const store = storeWithOne();
    const fetch: FetchLike = async () => ({
      ok: false,
      status: 429,
      headers: { get: (name: string) => (name.toLowerCase() === 'retry-after' ? '3600' : null) },
    });

    const result = await processOnce({ store, workerId: 'w1', leaseMs: 30_000, fetch, now: NOW });

    expect(result.outcome).toBe('retry');
    if (result.outcome === 'retry') expect(result.nextAttemptAt).toBe(NOW + 3_600_000);
  });

  it('keeps its own backoff when Retry-After is missing or not a number of seconds', async () => {
    const store = storeWithOne();
    const fetch: FetchLike = async () => ({
      ok: false,
      status: 503,
      headers: { get: () => 'soon' },
    });

    const result = await processOnce({ store, workerId: 'w1', leaseMs: 30_000, fetch, now: NOW });

    expect(result.outcome).toBe('retry');
    if (result.outcome === 'retry') expect(result.nextAttemptAt).toBe(NOW + exponentialBackoffMs(1));
  });

  it.each(['999999999999999999999', '86400000'])('caps Retry-After %s at the longest backoff', async (value) => {
    const store = storeWithOne();
    const fetch: FetchLike = async () => ({ ok: false, status: 503, headers: { get: () => value } });

    const result = await processOnce({ store, workerId: 'w1', leaseMs: 30_000, fetch, now: NOW });

    expect(result.outcome).toBe('retry');
    if (result.outcome === 'retry') {
      expect(Number.isSafeInteger(result.nextAttemptAt)).toBe(true);
      expect(result.nextAttemptAt).toBeLessThanOrEqual(NOW + DEFAULT_BACKOFF_CAP_MS);
    }
  });
});
