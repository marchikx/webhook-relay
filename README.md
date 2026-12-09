# webhook-relay — stop vanishing webhooks

[![CI](https://github.com/marchikx/webhook-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/marchikx/webhook-relay/actions/workflows/ci.yml)

**Who:** teams that emit or forward webhooks and cannot afford silent loss.  
**When:** after you’ve outgrown fire-and-forget `fetch` on the request thread.  
**Proof:** press “Fail a webhook” on https://marchikx.github.io/ops-hq-demo/ — same `OutboxStore` + `processOnce`.

Accept events with **202**, put them in an outbox, deliver with leases, exponential backoff, dead-letter, optional outbound HMAC, and lease fencing so a stale worker cannot corrupt status.

```bash
git clone https://github.com/marchikx/webhook-relay
cd webhook-relay && make verify
```

See `examples/express-relay.ts` for a 5-minute wiring sketch.

## Architecture

```mermaid
flowchart TB
  API[HTTP ingress] -->|202| OB[(Outbox)]
  W[Worker processOnce] -->|lease + optional HMAC| DEST[Subscriber]
  DEST -->|fail| W
  W -->|max attempts| DLQ[Dead letter]
```

## Tradeoffs (honest)

| Choice | Why |
|--------|-----|
| Lease fencing on deliver/fail | Stale workers cannot flip status after reclaim |
| Optional `hmacSecret` on `processOnce` | Signed outbound when you need it |
| At-least-once delivery | Receivers dedupe on the `x-webhook-id` header (stable across retries) |
| `pg` as optional adapter surface | Memory store for tests; Postgres schema included |

## Failure notes

Each note covers one failure on the delivery path: how to reproduce it, the test, the fix, and what was left out.

- [Worker crash between delivery and ack](docs/failure-notes/crash-between-delivery-and-ack.md)

MIT · Hire via https://github.com/marchikx/marchikx/issues/new?template=hire.md

## Soak check: flaky receiver

`npx vitest run tests/flakyReceiver.soak.test.ts` sends 100 webhooks to a receiver that rejects every third call with 503.
Measured result: 149 calls, 49 rejected, **100 of 100 delivered, 0 duplicates, 0 in dead-letter**. Turning retries off makes the test fail.
