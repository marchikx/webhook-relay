import { DEFAULT_BACKOFF_CAP_MS, exponentialBackoffMs } from './backoff.js';
import { buildSignedPayload, signHmacSha256 } from './hmac.js';
import type { LeaseFence, OutboxRepository } from './outbox.js';

export type FetchLike = (
  input: string,
  init?: { method?: string; headers?: Record<string, string>; body?: string; signal?: AbortSignal },
) => Promise<{
  ok: boolean;
  status: number;
  statusText?: string;
  headers?: { get(name: string): string | null };
}>;

export type ProcessOnceOptions = {
  store: OutboxRepository;
  workerId: string;
  leaseMs: number;
  fetch: FetchLike;
  maxAttempts?: number;
  now?: number;
  /** When set, outbound POSTs include X-Signature / X-Timestamp / X-Nonce HMAC headers. */
  hmacSecret?: string;
  /**
   * How long to wait for the receiver. Defaults to half the lease, so the attempt always ends
   * while this worker still holds the message and no other worker can send it a second time.
   */
  timeoutMs?: number;
};

export type ProcessOnceResult =
  | { outcome: 'idle' }
  | { outcome: 'delivered'; messageId: string }
  | { outcome: 'retry'; messageId: string; attempt: number; nextAttemptAt: number }
  | { outcome: 'dead'; messageId: string; attempt: number }
  /** The lease ran out mid-attempt and another worker owns the message; nothing was recorded. */
  | { outcome: 'lease-lost'; messageId: string };

const DEFAULT_MAX_ATTEMPTS = 5;

/** 4xx means the request itself is wrong; sending it again will not help. 408 and 429 are the exceptions. */
function isPermanentFailure(status: number): boolean {
  return status >= 400 && status < 500 && status !== 408 && status !== 429;
}

/** Retry-After in seconds (the HTTP-date form is not used by webhook receivers in practice). */
function retryAfterMs(response: Awaited<ReturnType<FetchLike>>): number | undefined {
  const raw = response.headers?.get('retry-after')?.trim();
  if (!raw || !/^\d{1,9}$/.test(raw)) return undefined;
  // A receiver cannot park a message for longer than our own longest backoff.
  return Math.min(Number(raw) * 1000, DEFAULT_BACKOFF_CAP_MS);
}

class DeliveryTimeoutError extends Error {
  constructor(ms: number) {
    super(`timeout after ${ms} ms`);
  }
}

/** Aborts the request and stops waiting even if the fetch implementation ignores the signal. */
async function fetchWithTimeout(
  fetch: FetchLike,
  url: string,
  init: NonNullable<Parameters<FetchLike>[1]>,
  timeoutMs: number,
): Promise<Awaited<ReturnType<FetchLike>>> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timedOut = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      reject(new DeliveryTimeoutError(timeoutMs));
    }, timeoutMs);
  });
  try {
    return await Promise.race([fetch(url, { ...init, signal: controller.signal }), timedOut]);
  } finally {
    clearTimeout(timer);
  }
}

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
    timeoutMs = Math.floor(options.leaseMs / 2),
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
    response = await fetchWithTimeout(
      fetch,
      claimed.targetUrl,
      {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          ...withoutReservedHeaders(claimed.headers),
          [DELIVERY_ID_HEADER]: claimed.id,
          ...authHeaders,
        },
        body: claimed.body,
      },
      timeoutMs,
    );
  } catch (err) {
    const error = err instanceof Error ? err.message : String(err);
    return handleFailure(store, claimed.id, claimed.attemptCount, error, maxAttempts, now, fence);
  }

  if (!response.ok) {
    const error = `HTTP ${response.status}${response.statusText ? ` ${response.statusText}` : ''}`;
    const permanent = isPermanentFailure(response.status);
    return handleFailure(store, claimed.id, claimed.attemptCount, error, maxAttempts, now, fence, {
      permanent,
      minDelayMs: retryAfterMs(response),
    });
  }

  // The receiver already has the message. If recording that fails, let the error surface and the
  // lease expire: the message is redelivered with the same id instead of being counted as failed.
  if ((await store.markDelivered(claimed.id, fence)) === false) {
    return { outcome: 'lease-lost', messageId: claimed.id };
  }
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
  { permanent = false, minDelayMs }: { permanent?: boolean; minDelayMs?: number } = {},
): Promise<ProcessOnceResult> {
  const attemptAfterFail = previousAttempts + 1;
  const moveToDeadLetter = permanent || attemptAfterFail >= maxAttempts;
  const nextAttemptAt = now + Math.max(exponentialBackoffMs(attemptAfterFail), minDelayMs ?? 0);
  if ((await store.markFailed(messageId, error, nextAttemptAt, moveToDeadLetter, fence)) === false) {
    return { outcome: 'lease-lost', messageId };
  }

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
