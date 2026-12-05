# order-events-pipeline

Event-driven order + notification pipeline. Small on purpose: two NestJS services, Kafka, Redis, Postgres. The point is the failure handling, not the business logic.

## Problem

A client creates an order; the customer must be notified exactly once, even when:
- the client retries the same request (network timeout, double click),
- the API crashes between saving the order and publishing the event,
- Kafka re-delivers a message,
- the notification provider is flaky or rejects the recipient.

## Architecture

```mermaid
flowchart LR
  C[Client] -- "POST /orders<br/>Idempotency-Key" --> API[order-api<br/>NestJS]
  API -- "SET NX lock +<br/>cached response" --> R[(Redis)]
  API -- "1 transaction:<br/>orders + outbox" --> PG[(Postgres)]
  RELAY[outbox relay<br/>in order-api] -- "poll FOR UPDATE<br/>SKIP LOCKED" --> PG
  RELAY -- "orders.created<br/>key = orderId" --> K[[Kafka]]
  K --> N[notifier<br/>NestJS]
  N -- "retry + backoff" --> P[provider stub]
  N -- "after max attempts<br/>or permanent error" --> DLQ[[orders.created.dlq]]
  N -- "notifications row<br/>UNIQUE event_id" --> PG
  N -- "PUBLISH order-updates" --> R
  R -- "SUBSCRIBE" --> API
  API -- "SSE /orders/stream" --> C
```

| Concern | How |
|---|---|
| Client retries | `Idempotency-Key` header. Redis `SET NX` lock; the first response is stored and replayed (`Idempotent-Replayed: true`). Same key + different body = 422. Concurrent duplicate = 409. |
| Redis loses data | `orders.idempotency_key` is `UNIQUE`; Postgres is the real guarantee, Redis is the fast path. |
| Crash between DB write and Kafka publish | Transactional outbox: order and event are written in one transaction; a relay publishes unpublished rows. |
| Kafka re-delivery | At-least-once end to end. Consumer skips seen `eventId`s (Redis) and the `notifications` insert is `ON CONFLICT DO NOTHING`. |
| Flaky provider | Up to 3 attempts, exponential backoff with jitter. |
| Poison message / permanent failure | Straight to `orders.created.dlq` with error + attempt headers; order marked `NOTIFY_FAILED`. |
| Ordering | Kafka key = `orderId`, so all events for one order land on one partition, in order. |
| Live UI | Notifier publishes to Redis pub/sub; every API replica fans it out to its SSE clients. |

## Trade-offs (what I'd change at scale)

- **Polling relay** (100 ms when idle) is simple and works with any Postgres. At higher volume: `LISTEN/NOTIFY` to wake it, or Debezium CDC on the WAL so the API does no publishing at all.
- **In-process retries** block the partition for up to ~1.5 s. Fine at this size; with slow providers use delayed retry topics (`orders.retry.5s`, `orders.retry.1m`) so the main topic keeps flowing.
- **Exactly-once is not claimed.** The provider call itself can happen twice if the notifier dies after sending but before recording. Real providers accept an idempotency key; `eventId` is meant for that.
- **Outbox rows are never pruned.** Add a periodic delete of published rows.
- **Redis pub/sub is fire-and-forget**: an SSE client that is disconnected misses updates. Clients re-fetch `GET /orders/:id` on reconnect; use Redis Streams if replay matters.
- Single Kafka broker, no auth, no TLS. It is a demo stack.

## Run

```bash
docker compose up --build
```

```bash
# create (run twice: second call is replayed, same id)
curl -i -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"customerId":"c1","amountCents":500}'

# live status updates
curl -N localhost:3000/orders/stream

# customerId starting with "bounce" -> permanent failure -> DLQ
curl -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-2' -d '{"customerId":"bounce-1","amountCents":500}'
```

Tests (idempotency + retry logic): `npm ci && npm test`

Load test: `docker compose --profile load run --rm k6`

## Numbers

Measured by the [CI workflow](.github/workflows/ci.yml) on a GitHub Actions `ubuntu-latest` runner (whole stack on one VM), k6 ramping to 50 virtual users for 60 s, 5% transient provider failures, 2% bouncing customers, 10% client retries.

NUMBERS_PLACEHOLDER

## Layout

```
src/api/        order-api: controller, idempotency, outbox relay, SSE
src/notifier/   consumer, retry/backoff, provider stub
db/init.sql     schema (orders, outbox, notifications)
load/orders.js  k6 script
```
