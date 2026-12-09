import { describe, expect, it } from 'vitest';
import { processOnce } from '../src/deliveryWorker.js';
import { verifyHmacSha256 } from '../src/hmac.js';
import { IdempotencyStore } from '../src/idempotency.js';
import { OutboxStore } from '../src/outbox.js';
const LEASE_MS = 30_000;
const secret = ['relay', 'test', 'secret'].join('-');
/** A receiver that dedupes on the delivery id, the way the README asks receivers to. */
function dedupingReceiver() {
    const seen = new IdempotencyStore();
    const received = [];
    let applied = 0;
    const fetch = async (_url, init) => {
        const headers = init?.headers ?? {};
        received.push({ headers, body: init?.body ?? '' });
        const key = headers['x-webhook-id'];
        if (key === undefined || seen.rememberKey(key, 24 * 60 * 60 * 1000)) {
            applied += 1;
        }
        return { ok: true, status: 200 };
    };
    return { fetch, received, applied: () => applied };
}
/** The worker process dies after the POST succeeded but before the outbox row was updated. */
function crashingStore(inner) {
    const crash = () => {
        throw new Error('worker killed before ack');
    };
    return {
        claimWithLease: (workerId, leaseMs, now) => inner.claimWithLease(workerId, leaseMs, now),
        markDelivered: crash,
        markFailed: crash,
    };
}
describe('worker crash between delivery and ack', () => {
    it('redelivers after the lease expires with the same delivery id, so the receiver applies it once', async () => {
        const store = new OutboxStore();
        const msg = store.enqueue({ targetUrl: 'https://receiver.test/hook', body: '{"order":"A-1"}' }, 0);
        const receiver = dedupingReceiver();
        await expect(processOnce({ store: crashingStore(store), workerId: 'w1', leaseMs: LEASE_MS, fetch: receiver.fetch, now: 0 })).rejects.toThrow('worker killed before ack');
        const second = await processOnce({ store, workerId: 'w2', leaseMs: LEASE_MS, fetch: receiver.fetch, now: LEASE_MS + 1 });
        expect(second).toEqual({ outcome: 'delivered', messageId: msg.id });
        expect(receiver.received).toHaveLength(2);
        expect(receiver.received[0].headers['x-webhook-id']).toBe(msg.id);
        expect(receiver.received[1].headers['x-webhook-id']).toBe(msg.id);
        expect(receiver.applied()).toBe(1);
    });
    it('keeps the delivery id stable and covered by the signature when HMAC is on', async () => {
        const store = new OutboxStore();
        const msg = store.enqueue({ targetUrl: 'https://receiver.test/hook', body: '{"order":"A-2"}' }, 0);
        const receiver = dedupingReceiver();
        await expect(processOnce({ store: crashingStore(store), workerId: 'w1', leaseMs: LEASE_MS, fetch: receiver.fetch, now: 0, hmacSecret: secret })).rejects.toThrow();
        await processOnce({ store, workerId: 'w2', leaseMs: LEASE_MS, fetch: receiver.fetch, now: LEASE_MS + 1, hmacSecret: secret });
        for (const { headers, body } of receiver.received) {
            expect(headers['x-nonce']).toBe(msg.id);
            expect(verifyHmacSha256(secret, body, headers['x-timestamp'], headers['x-nonce'], headers['x-signature'])).toBe(true);
        }
        expect(receiver.applied()).toBe(1);
    });
    it('does not let a caller header override the delivery id', async () => {
        const store = new OutboxStore();
        const msg = store.enqueue({ targetUrl: 'https://receiver.test/hook', body: '{}', headers: { 'X-Webhook-Id': 'spoofed', 'x-tenant': 't1' } }, 0);
        const receiver = dedupingReceiver();
        await processOnce({ store, workerId: 'w1', leaseMs: LEASE_MS, fetch: receiver.fetch, now: 0 });
        const sent = receiver.received[0].headers;
        expect(sent['x-webhook-id']).toBe(msg.id);
        expect(sent['X-Webhook-Id']).toBeUndefined();
        expect(sent['x-tenant']).toBe('t1');
    });
});
describe('ack failure after a successful POST', () => {
    it('is not counted as a failed delivery attempt', async () => {
        const store = new OutboxStore();
        const msg = store.enqueue({ targetUrl: 'https://receiver.test/hook', body: '{}' }, 0);
        let ackCalls = 0;
        const flakyAck = {
            claimWithLease: (w, l, n) => store.claimWithLease(w, l, n),
            markDelivered: (id, fence) => {
                ackCalls += 1;
                if (ackCalls === 1)
                    throw new Error('outbox database unavailable');
                return store.markDelivered(id, fence);
            },
            markFailed: (...args) => store.markFailed(...args),
        };
        const receiver = dedupingReceiver();
        await expect(processOnce({ store: flakyAck, workerId: 'w1', leaseMs: LEASE_MS, fetch: receiver.fetch, now: 0, maxAttempts: 1 })).rejects.toThrow('outbox database unavailable');
        expect(store.listDeadLetters()).toHaveLength(0);
        expect(store.get(msg.id)?.attemptCount).toBe(0);
        const retry = await processOnce({ store: flakyAck, workerId: 'w2', leaseMs: LEASE_MS, fetch: receiver.fetch, now: LEASE_MS + 1, maxAttempts: 1 });
        expect(retry.outcome).toBe('delivered');
        expect(receiver.applied()).toBe(1);
    });
});
