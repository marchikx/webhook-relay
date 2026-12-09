export declare function enqueueEvent(targetUrl: string, body: unknown): string;
export declare function tickWorker(workerId?: string): Promise<string>;
export declare function verifyInbound(rawBody: string, timestamp: string, nonce: string, sig: string): boolean;
/**
 * Receiver side: apply each delivery once, answer 2xx for repeats so the relay stops retrying.
 * Dedupe on x-nonce, which the signature covers (the relay sets it to the delivery id); an
 * x-webhook-id that differs from it is refused, so a replay cannot pose as a new delivery.
 */
export declare function handleInbound(headers: Record<string, string>, rawBody: string, apply: (body: string) => void, nowSec?: number): number;
