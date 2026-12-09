import { describe, expect, it } from 'vitest';
import { processOnce } from '../src/deliveryWorker.js';
import { OutboxStore } from '../src/outbox.js';
// Soak check: 100 webhooks against a receiver that rejects every third call with 503.
// Proves: nothing is lost, nothing reaches the dead-letter queue, each event lands once.
describe('flaky receiver soak', () => {
    it('delivers 100 of 100 events while the receiver rejects every third call', async () => {
        const EVENTS = 100;
        const store = new OutboxStore();
        let now = 1_000_000;
        for (let i = 0; i < EVENTS; i++) {
            store.enqueue({ targetUrl: 'https://receiver.test/hook', body: JSON.stringify({ id: i }) }, now);
        }
        let calls = 0;
        let rejected = 0;
        const received = new Map();
        const fetch = async (_url, init) => {
            calls += 1;
            if (calls % 3 === 0) {
                rejected += 1;
                return { ok: false, status: 503, statusText: 'Service Unavailable' };
            }
            const body = init?.body ?? '';
            received.set(body, (received.get(body) ?? 0) + 1);
            return { ok: true, status: 200 };
        };
        for (let step = 0; step < EVENTS * 20; step++) {
            const r = await processOnce({ store, workerId: 'w', leaseMs: 30_000, fetch, now });
            if (r.outcome === 'retry')
                now = Math.max(now, r.nextAttemptAt);
            if (r.outcome === 'idle') {
                if (received.size === EVENTS)
                    break;
                now += 60_000;
            }
        }
        const duplicates = [...received.values()].filter((n) => n > 1).length;
        console.log(`soak: events=${EVENTS} calls=${calls} rejected=${rejected} delivered=${received.size} duplicates=${duplicates} dead=${store.listDeadLetters().length}`);
        expect(rejected).toBeGreaterThan(30);
        expect(received.size).toBe(EVENTS);
        expect(duplicates).toBe(0);
        expect(store.listDeadLetters()).toHaveLength(0);
    });
});
