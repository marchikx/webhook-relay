/**
 * Minimal Express-shaped sketch (no express dependency): enqueue + processOnce loop.
 * Run after `npm run build` conceptually — copy into an Express route in real apps.
 */
import { IdempotencyStore, OutboxStore, processOnce, verifyHmacSha256 } from '../src/index.js';

const store = new OutboxStore();
function hmacSecret(): string {
  const value = process.env.WEBHOOK_HMAC_SECRET;
  if (!value) throw new Error('WEBHOOK_HMAC_SECRET is not set');
  return value;
}

export function enqueueEvent(targetUrl: string, body: unknown): string {
  const raw = JSON.stringify(body);
  const msg = store.enqueue({
    targetUrl,
    body: raw,
    headers: { 'x-demo': 'express-relay' },
  });
  return msg.id;
}

export async function tickWorker(workerId = 'express-1'): Promise<string> {
  const result = await processOnce({
    store,
    workerId,
    leaseMs: 15_000,
    hmacSecret: hmacSecret(),
    fetch: async (url, init) => {
      // Replace with global fetch in Node 18+
      const res = await fetch(url, {
        method: init?.method ?? 'POST',
        headers: init?.headers,
        body: init?.body,
      });
      return { ok: res.ok, status: res.status, statusText: res.statusText };
    },
  });
  return result.outcome;
}

export function verifyInbound(rawBody: string, timestamp: string, nonce: string, sig: string): boolean {
  // Constant-time comparison; a plain === leaks how many leading characters matched.
  return verifyHmacSha256(hmacSecret(), rawBody, timestamp, nonce, sig);
}

const applied = new IdempotencyStore();
const KEEP_IDS_MS = 7 * 24 * 60 * 60 * 1000; // longer than the whole retry window
const MAX_SKEW_SEC = 300;

/**
 * Receiver side: apply each delivery once, answer 2xx for repeats so the relay stops retrying.
 * Dedupe on x-nonce, which the signature covers (the relay sets it to the delivery id); an
 * x-webhook-id that differs from it is refused, so a replay cannot pose as a new delivery.
 */
export function handleInbound(
  headers: Record<string, string>,
  rawBody: string,
  apply: (body: string) => void,
  nowSec: number = Math.floor(Date.now() / 1000),
): number {
  const timestamp = headers['x-timestamp'] ?? '';
  const nonce = headers['x-nonce'] ?? '';
  if (!verifyInbound(rawBody, timestamp, nonce, headers['x-signature'] ?? '')) return 401;
  if (!/^\d+$/.test(timestamp) || Math.abs(nowSec - Number(timestamp)) > MAX_SKEW_SEC) return 401;
  if (!nonce || (headers['x-webhook-id'] ?? nonce) !== nonce) return 400;
  if (applied.seenKey(nonce)) return 200;
  apply(rawBody);
  applied.rememberKey(nonce, KEEP_IDS_MS);
  return 200;
}

if (import.meta.url === `file://${process.argv[1]?.replace(/\\/g, '/')}`) {
  const id = enqueueEvent('https://httpbin.org/status/200', { hello: 'relay' });
  console.log('enqueued', id);
}
