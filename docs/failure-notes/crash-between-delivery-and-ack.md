# Worker crash between delivery and ack

## What breaks

A worker claims a message, POSTs it, and the receiver returns 200. Before the worker marks the row delivered, the process dies or the outbox database drops the connection. The lease expires and another worker POSTs the message again. The receiver could not tell this was a repeat: every attempt carried a fresh random nonce and no message id. An order webhook could create two orders.

Second problem on the same path: if `markDelivered` threw, the worker handled it as a failed delivery. The attempt count went up, and at `maxAttempts` a message the receiver already had went to dead-letter.

## How to reproduce

`tests/crashBeforeAck.test.ts`. A store wrapper that throws on ack simulates the crash; a second worker runs after the lease expires. Before the fix the receiver saw no id and applied the order twice, and the last case put a delivered message in dead-letter.

## Why this fix

Every attempt sends `x-webhook-id` equal to the outbox message id. With HMAC on, the same id is the signed `x-nonce`. Receivers dedupe on `x-nonce`, because `x-webhook-id` is not signed and a replay could carry a new one. The signing format is unchanged, and caller headers with these names are dropped in any letter case. An ack failure now propagates; lease expiry already handles redelivery. `examples/express-relay.ts` shows the receiver side.

## Out of scope

- Exactly-once delivery. The relay cannot know what the receiver committed.
- How long receivers keep seen ids. It must exceed the retry window.
- An ack that keeps failing is never counted, so the message is redelivered on every lease expiry with no cap.
