import { exponentialBackoffMs } from './backoff.js';
import { buildSignedPayload, signHmacSha256 } from './hmac.js';
import type { LeaseFence, OutboxRepository } from './outbox.js';

export type FetchLike = (
  input: string,
  init?: { method?: string; headers?: Record<string, string>; body?: string },
) => Promise<{ ok: boolean; status: number; statusText?: string }>;

export type ProcessOnceOptions = {
  store: OutboxRepository;
  workerId: string;
  leaseMs: number;
  fetch: FetchLike;
  maxAttempts?: number;
  now?: number;
  /** When set, outbound POSTs include X-Signature / X-Timestamp / X-Nonce HMAC headers. */
  hmacSecret?: string;
};

export type ProcessOnceResult =
  | { outcome: 'idle' }
  | { outcome: 'delivered'; messageId: string }
  | { outcome: 'retry'; messageId: string; attempt: number; nextAttemptAt: number }
  | { outcome: 'dead'; messageId: string; attempt: number };

const DEFAULT_MAX_ATTEMPTS = 5;

/** Sent on every attempt with the outbox message id. Receivers dedupe on it. */
export const DELIVERY_ID_HEADER = 'x-webhook-id';

/**
 * The nonce is the outbox message id: stable across retries and redeliveries, and covered by the
 * signature, so a receiver can dedupe on it. The timestamp still changes on every attempt.
 */
function signedHeaders(secret: string, messageId: string, body: string, now: number): Record<string, string> {
  const timestamp = String(Math.floor(now / 1000));
  const signature = signHmacSha256(secret, buildSignedPayload(body, timestamp, messageId));
  return {
    'x-timestamp': timestamp,
    'x-nonce': messageId,
    'x-signature': signature,
  };
}

const RESERVED_HEADERS = new Set([DELIVERY_ID_HEADER, 'x-timestamp', 'x-nonce', 'x-signature']);

/** Header names are case-insensitive, so `X-Webhook-Id` from a caller must not ride along next to ours. */
function withoutReservedHeaders(headers: Record<string, string>): Record<string, string> {
  return Object.fromEntries(
    Object.entries(headers).filter(([name]) => !RESERVED_HEADERS.has(name.toLowerCase())),
  );
}

export async function processOnce(
  options: ProcessOnceOptions,
): Promise<ProcessOnceResult> {
  const {
    store,
    workerId,
    leaseMs,
    fetch,
    maxAttempts = DEFAULT_MAX_ATTEMPTS,
    now = Date.now(),
    hmacSecret,
  } = options;

  const claimed = await store.claimWithLease(workerId, leaseMs, now);
  if (!claimed) {
    return { outcome: 'idle' };
  }

  const fence: LeaseFence = {
    workerId,
    leaseUntil: claimed.leaseUntil ?? now + leaseMs,
  };

  let response: Awaited<ReturnType<FetchLike>>;
  try {
    const authHeaders = hmacSecret ? signedHeaders(hmacSecret, claimed.id, claimed.body, now) : {};
    response = await fetch(claimed.targetUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...withoutReservedHeaders(claimed.headers),
        [DELIVERY_ID_HEADER]: claimed.id,
        ...authHeaders,
      },
      body: claimed.body,
    });
  } catch (err) {
    const error = err instanceof Error ? err.message : String(err);
    return handleFailure(store, claimed.id, claimed.attemptCount, error, maxAttempts, now, fence);
  }

  if (!response.ok) {
    const error = `HTTP ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`;
    return handleFailure(store, claimed.id, claimed.attemptCount, error, maxAttempts, now, fence);
  }

  // The receiver already has the message. If recording that fails, let the error surface and the
  // lease expire: the message is redelivered with the same id instead of being counted as failed.
  await store.markDelivered(claimed.id, fence);
  return { outcome: 'delivered', messageId: claimed.id };
}

async function handleFailure(
  store: OutboxRepository,
  messageId: string,
  previousAttempts: number,
  error: string,
  maxAttempts: number,
  now: number,
  fence: LeaseFence,
): Promise<ProcessOnceResult> {
  const attemptAfterFail = previousAttempts + 1;
  const moveToDeadLetter = attemptAfterFail >= maxAttempts;
  const nextAttemptAt = now + exponentialBackoffMs(attemptAfterFail);
  await store.markFailed(messageId, error, nextAttemptAt, moveToDeadLetter, fence);

  if (moveToDeadLetter) {
    return { outcome: 'dead', messageId, attempt: attemptAfterFail };
  }

  return {
    outcome: 'retry',
    messageId,
    attempt: attemptAfterFail,
    nextAttemptAt,
  };
}
