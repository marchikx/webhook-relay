export declare function enqueueEvent(targetUrl: string, body: unknown): string;
export declare function tickWorker(workerId?: string): Promise<string>;
export declare function verifyInbound(rawBody: string, timestamp: string, nonce: string, sig: string): boolean;
/** Receiver side: apply each delivery id once, answer 2xx for repeats so the relay stops retrying. */
export declare function handleInbound(headers: Record<string, string>, rawBody: string, apply: (body: string) => void): number;
