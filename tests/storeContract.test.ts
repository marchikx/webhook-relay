import { describe, expect, it } from 'vitest';
import { OutboxStore } from '../src/outbox.js';
import { processOnce } from '../src/deliveryWorker.js';

const hook = { targetUrl: 'https://example.test/hook', body: '{}' };

describe('in-memory outbox keeps the same contract as Postgres', () => {
  it('re-enqueueing a delivered id does not send it again', async () => {
    const store = new OutboxStore();
    store.enqueue({ ...hook, id: 'evt-1' }, 0);
    await processOnce({ store, workerId: 'w', leaseMs: 10_000, now: 0, fetch: async () => ({ ok: true, status: 200 }) });

    const again = store.enqueue({ ...hook, id: 'evt-1', body: '{"changed":true}' }, 1);

    expect(again.status).toBe('delivered');
    expect(store.claimWithLease('w', 10_000, 2)).toBeNull();
  });

  it('re-enqueueing a dead id leaves it dead', () => {
    const store = new OutboxStore();
    store.enqueue({ ...hook, id: 'evt-2' }, 0);
    store.claimWithLease('w', 10_000, 0);
    store.markFailed('evt-2', 'HTTP 410', 0, true);

    expect(store.enqueue({ ...hook, id: 'evt-2' }, 1).status).toBe('dead');
    expect(store.claimWithLease('w', 10_000, 2)).toBeNull();
  });
});

describe('a worker that lost its lease says so', () => {
  it('reports lease-lost instead of delivered', async () => {
    const store = new OutboxStore();
    store.enqueue({ ...hook, id: 'evt-3' }, 0);
    const result = await processOnce({
      store,
      workerId: 'slow',
      leaseMs: 1_000,
      now: 0,
      fetch: async () => {
        // While this worker waits, its lease runs out and another worker takes the message.
        store.claimWithLease('fast', 1_000, 5_000);
        return { ok: true, status: 200 };
      },
    });

    expect(result).toEqual({ outcome: 'lease-lost', messageId: 'evt-3' });
    expect(store.get('evt-3')?.leasedBy).toBe('fast');
  });
});

describe('redrive: a person sends a dead message again', () => {
  it('moves it back to pending with a fresh attempt count', () => {
    const store = new OutboxStore();
    store.enqueue({ ...hook, id: 'evt-4' }, 0);
    store.claimWithLease('w', 10_000, 0);
    store.markFailed('evt-4', 'HTTP 503', 0, true);

    expect(store.redrive('evt-4', 100)).toBe(true);
    expect(store.listDeadLetters()).toHaveLength(0);
    const claimed = store.claimWithLease('w', 10_000, 100);
    expect(claimed).toMatchObject({ id: 'evt-4', attemptCount: 0 });
  });

  it('returns false for an id that is not dead', () => {
    const store = new OutboxStore();
    store.enqueue({ ...hook, id: 'evt-5' }, 0);
    expect(store.redrive('evt-5', 1)).toBe(false);
    expect(store.redrive('missing', 1)).toBe(false);
  });
});
