# webhook-relay — stop vanishing webhooks

**Package name:** `@xmarchik/webhook-relay`. npm rejects publishing the unscoped name `webhook-relay` (403 from the registry, no package of that name exists), so this one is published under the owner's scope. The GitHub repository keeps its name.

[![CI](https://github.com/marchikx/webhook-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/marchikx/webhook-relay/actions/workflows/ci.yml) [![npm](https://img.shields.io/npm/v/@xmarchik/webhook-relay.svg)](https://www.npmjs.com/package/@xmarchik/webhook-relay)

```bash
npm install @xmarchik/webhook-relay
```

**Who:** teams that emit or forward webhooks and cannot afford silent loss.  
**When:** after you’ve outgrown fire-and-forget `fetch` on the request thread.  
**See it:** press “Fail a webhook” on https://marchikx.github.io/ops-hq-demo/ — same `OutboxStore` + `processOnce`.

Accept events with **202**, put them in an outbox, deliver with leases, exponential backoff, dead-letter, optional outbound HMAC, and lease fencing so a stale worker cannot corrupt status.

```bash
npm ci
npm run verify          # typecheck, then tests (`make verify` runs the same)
```

The Postgres tests are skipped without a database; CI runs them against Postgres 16 (`TEST_DATABASE_URL=postgresql://… npm run verify`).

See `examples/express-relay.ts` for a 5-minute wiring sketch.

## Architecture

```mermaid
flowchart TB
  API[HTTP ingress] -->|202| OB[(Outbox)]
  W[Worker processOnce] -->|lease + optional HMAC| DEST[Subscriber]
  DEST -->|fail| W
  W -->|max attempts| DLQ[Dead letter]
```

## Tradeoffs

| Choice | Why |
|--------|-----|
| Lease fencing on deliver/fail | Stale workers cannot flip status after reclaim; such a worker gets `outcome: 'lease-lost'` instead of a false `delivered` |
| Idempotent enqueue | Re-enqueueing an id that exists (pending, delivered or dead) returns the stored row unchanged, in memory and in Postgres |
| Redrive | `store.redrive(id)` puts a dead message back to pending with a fresh attempt count, for a person who fixed the receiver |
| Optional `hmacSecret` on `processOnce` | Signed outbound when you need it |
| At-least-once delivery | Receivers dedupe on the delivery id: `x-nonce` when HMAC is on (covered by the signature), `x-webhook-id` otherwise. Both stay the same across retries; see `examples/express-relay.ts` |
| Receiver timeout | Each attempt gives up after `timeoutMs` (default: half the lease) and aborts the request, so it ends while the worker still holds the lease and no second worker sends the same message |
| Permanent failures | 4xx other than 408 and 429 goes straight to dead-letter: resending a request the receiver rejected does not help. A receiver that answers 404 or 401 during its own deploy therefore dead-letters events; redrive them once it is back |
| `Retry-After` | On any retryable failure the next attempt waits at least the seconds the receiver asked for, capped at the 12-hour backoff ceiling |
| `pg` as optional adapter surface | Memory store for tests; Postgres schema included |

Not covered: pruning delivered rows (the schema has no delivery timestamp, so add one or delete `status = 'delivered'` rows on your own schedule), and the HTTP-date form of `Retry-After`.

## Failure notes

Each note covers one failure on the delivery path: how to reproduce it, the test, the fix, and what was left out.

- [Worker crash between delivery and ack](docs/failure-notes/crash-between-delivery-and-ack.md)

## Soak check: flaky receiver

`npx vitest run tests/flakyReceiver.soak.test.ts` sends 100 webhooks to a receiver that rejects every third call with 503.
Measured result: 149 calls, 49 rejected, **100 of 100 delivered, 0 in dead-letter**. Turning retries off makes the test fail. It runs one worker and never crashes it, so it says nothing about duplicates; the crash case is covered by `tests/crashBeforeAck.test.ts`.

MIT — see [LICENSE](LICENSE).
