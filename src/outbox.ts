export type OutboxStatus = 'pending' | 'leased' | 'delivered' | 'dead';

export type OutboxMessage = {
  id: string;
  targetUrl: string;
  body: string;
  headers: Record<string, string>;
  attemptCount: number;
  status: OutboxStatus;
  createdAt: number;
  leasedBy?: string;
  leaseUntil?: number;
  nextAttemptAt: number;
  lastError?: string;
};

export type EnqueueInput = {
  targetUrl: string;
  body: string;
  headers?: Record<string, string>;
  id?: string;
};

export type LeaseFence = {
  workerId: string;
  leaseUntil: number;
};

type Awaitable<T> = T | Promise<T>;

/** What the delivery worker needs; implemented by `OutboxStore` (memory) and `PostgresOutboxStore`. */
export interface OutboxRepository {
  claimWithLease(workerId: string, leaseMs: number, now?: number): Awaitable<OutboxMessage | null>;
  /** Returns false when the fence no longer matches (another worker holds the message). */
  markDelivered(id: string, fence?: LeaseFence): Awaitable<boolean | void>;
  markFailed(
    id: string,
    error: string,
    nextAttemptAt: number,
    moveToDeadLetter: boolean,
    fence?: LeaseFence,
  ): Awaitable<boolean | void>;
}

function createId(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return globalThis.crypto.randomUUID();
  }
  return `msg_${Date.now()}_${Math.random().toString(16).slice(2)}`;
}

export class OutboxStore implements OutboxRepository {
  private readonly messages = new Map<string, OutboxMessage>();
  private readonly deadLetters = new Map<string, OutboxMessage>();

  /** Idempotent on `id`: re-enqueueing an existing id returns the stored message unchanged. */
  enqueue(input: EnqueueInput, now: number = Date.now()): OutboxMessage {
    const id = input.id ?? createId();
    const existing = this.messages.get(id) ?? this.deadLetters.get(id);
    if (existing) {
      return { ...existing };
    }
    const message: OutboxMessage = {
      id,
      targetUrl: input.targetUrl,
      body: input.body,
      headers: input.headers ?? {},
      attemptCount: 0,
      status: 'pending',
      createdAt: now,
      nextAttemptAt: now,
    };
    this.messages.set(id, message);
    return { ...message };
  }

  claimWithLease(
    workerId: string,
    leaseMs: number,
    now: number = Date.now(),
  ): OutboxMessage | null {
    for (const message of this.messages.values()) {
      if (message.status === 'delivered' || message.status === 'dead') {
        continue;
      }
      if (message.nextAttemptAt > now) {
        continue;
      }
      if (message.status === 'leased' && message.leaseUntil && message.leaseUntil > now) {
        continue;
      }
      message.status = 'leased';
      message.leasedBy = workerId;
      message.leaseUntil = now + leaseMs;
      return { ...message };
    }
    return null;
  }

  get(id: string): OutboxMessage | undefined {
    const m = this.messages.get(id);
    return m ? { ...m } : undefined;
  }

  private assertFence(message: OutboxMessage, fence?: LeaseFence): boolean {
    if (!fence) {
      return true;
    }
    return message.leasedBy === fence.workerId && message.leaseUntil === fence.leaseUntil;
  }

  markDelivered(id: string, fence?: LeaseFence): boolean {
    const message = this.messages.get(id);
    if (!message) {
      return false;
    }
    if (!this.assertFence(message, fence)) {
      return false;
    }
    message.status = 'delivered';
    message.leasedBy = undefined;
    message.leaseUntil = undefined;
    message.lastError = undefined;
    return true;
  }

  markFailed(
    id: string,
    error: string,
    nextAttemptAt: number,
    moveToDeadLetter: boolean,
    fence?: LeaseFence,
  ): boolean {
    const message = this.messages.get(id);
    if (!message) {
      return false;
    }
    if (!this.assertFence(message, fence)) {
      return false;
    }
    message.attemptCount += 1;
    message.lastError = error;
    message.leasedBy = undefined;
    message.leaseUntil = undefined;

    if (moveToDeadLetter) {
      message.status = 'dead';
      message.nextAttemptAt = nextAttemptAt;
      this.deadLetters.set(id, { ...message });
      this.messages.delete(id);
      return true;
    }

    message.status = 'pending';
    message.nextAttemptAt = nextAttemptAt;
    return true;
  }

  /** Sends a dead message again: back to pending, due now, with a fresh attempt count. */
  redrive(id: string, now: number = Date.now()): boolean {
    const dead = this.deadLetters.get(id);
    if (!dead) {
      return false;
    }
    this.deadLetters.delete(id);
    this.messages.set(id, { ...dead, status: 'pending', attemptCount: 0, nextAttemptAt: now });
    return true;
  }

  listDeadLetters(): OutboxMessage[] {
    return [...this.deadLetters.values()].map((m) => ({ ...m }));
  }
}
