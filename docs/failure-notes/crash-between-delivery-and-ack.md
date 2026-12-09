# Worker crash between delivery and ack

## What breaks

A worker claims a message, POSTs it, and the receiver returns 200. Before the worker can mark the row delivered, the process dies or the outbox database drops the connection. The lease expires, another worker claims the message and POSTs it again. The receiver had no way to see it was a repeat: every attempt carried a fresh random nonce and no message id. An order webhook could create two orders.

There was a second problem on the same path. If `markDelivered` threw inside the worker, the error was handled as a failed delivery. The attempt count went up, and with `maxAttempts` reached a message the receiver already had went to dead-letter.

## How to reproduce

`tests/crashBeforeAck.test.ts`. A store wrapper that throws on ack simulates the crash. A second worker runs after the lease expires. The receiver dedupes on `x-webhook-id`. Before the fix it saw no id and applied the order twice. The last case shows the delivered message landing in dead-letter.

## Why this fix

Every attempt now sends `x-webhook-id` equal to the outbox message id. With HMAC on, the same id is the signed nonce, so the dedupe key cannot be changed without breaking the signature. The signing format is unchanged. Caller headers with those names, in any letter case, are dropped. An ack failure now propagates instead of being counted; the lease expiry already handles redelivery.

Receivers should store the id and return 2xx for an id they have already applied.

## Out of scope

- Exactly-once delivery. The relay cannot know what the receiver committed; dedupe stays on the receiver side.
- How long receivers keep seen ids. It must be longer than the whole retry window.
- The nonce no longer changes per attempt. Replay protection relies on the timestamp window plus id dedupe.
