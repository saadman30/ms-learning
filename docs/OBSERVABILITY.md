# Observability & Debugging Guide

This document tells you **exactly how to debug** the ms-learning microservices stack. You already have `/metrics`, structured JSON logs, queue depth, outbox backlog, and correlation IDs — this guide shows how to use them together.

**Related docs:** [SAGA_GUIDE.md](./SAGA_GUIDE.md) (flow), [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) (topology), [FAILURE_MATRIX.md](./FAILURE_MATRIX.md) (failure modes), [EVENT_CONTRACTS.md](./EVENT_CONTRACTS.md) (event shapes).

---

## Table of contents

1. [Endpoints and ports](#1-endpoints-and-ports)
2. [Trace one order with `correlationId`](#2-trace-one-order-with-correlationid)
3. [Which service logs to check](#3-which-service-logs-to-check)
4. [Metrics: queue backlog and consumer health](#4-metrics-queue-backlog-and-consumer-health)
5. [RabbitMQ Management UI](#5-rabbitmq-management-ui)
6. [Where is my event stuck?](#6-where-is-my-event-stuck)
7. [Common symptoms and diagnosis](#7-common-symptoms-and-diagnosis)
8. [Experiment scripts](#8-experiment-scripts)

---

## 1. Endpoints and ports

| What | URL |
|------|-----|
| Order API | http://localhost:3001 |
| Inventory API | http://localhost:3002 |
| Notification API | http://localhost:3003 |
| Metrics (each service) | `GET /metrics` on ports 3001–3003 |
| RabbitMQ Management UI | http://localhost:15672 (`guest` / `guest`) |
| Postgres (order / inventory / notification) | localhost `5433` / `5434` / `5435` |

All services log **one JSON object per line** to stdout. Docker Compose aggregates them:

```bash
docker compose logs -f order-service inventory-service notification-service
```

---

## 2. Trace one order with `correlationId`

A `correlationId` is the **end-to-end trace ID** for one saga instance. It is set at the HTTP edge and copied into every event and log line.

### How it is created

1. Client sends `x-correlation-id` header on `POST /orders`, **or**
2. `CorrelationMiddleware` generates a UUID if the header is missing.
3. The response includes the same header; the JSON body also returns `correlationId`.
4. Every domain event (`OrderCreated`, `InventoryReserved`, …) carries the same `correlationId` in its envelope.

### Step-by-step: trace a happy path

**1. Create an order with a known correlation ID:**

```bash
CID="my-trace-001"

curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H "x-correlation-id: $CID" \
  -H 'Idempotency-Key: trace-demo-1' \
  -d '{"productId":1,"quantity":1}' | jq .
```

Note `orderId` from the response (e.g. `1`).

**2. Grep all services for that ID:**

```bash
docker compose logs 2>&1 | grep "$CID" | jq -c '{service: .serviceName, message, status, eventType, orderId}'
```

If `jq` fails on non-JSON lines, fall back to plain grep:

```bash
docker compose logs 2>&1 | grep "$CID"
```

**3. Poll order state until terminal:**

```bash
watch -n1 "curl -s http://localhost:3001/orders/1 | jq '{id, status, correlation_id, saga}'"
```

**4. Expected log sequence (happy path):**

| Order | Service | `status` / key message |
|-------|---------|------------------------|
| 1 | order-service | `INVENTORY_REQUESTED` — "Order created — saga started" |
| 2 | order-service | `published` — "Event published from outbox" (`eventType: OrderCreated`) |
| 3 | inventory-service | `received` → `reserved` — "Inventory reserved" |
| 4 | inventory-service | `published` — `InventoryReserved` |
| 5 | order-service | `received` → `processed` — consumer handled `InventoryReserved` |
| 6 | order-service | `CONFIRMED` — "Saga step: order confirmed" |
| 7 | order-service | `published` — `OrderConfirmed` |
| 8 | notification-service | `received` → `processed` → `sent` — "Notification sent" |

**5. Retrieve correlation ID from an existing order (if you forgot to set the header):**

```bash
curl -s http://localhost:3001/orders/1 | jq '.correlation_id'
```

Then grep logs with that value.

### Filter logs by service

```bash
# One service only
docker compose logs order-service 2>&1 | grep "$CID"

# Follow live while reproducing a bug
docker compose logs -f inventory-service 2>&1 | grep --line-buffered "$CID"
```

### Filter by `eventId` (consumer idempotency key)

Each emission has a unique `eventId`. Use it when debugging duplicate delivery:

```bash
EID="0e231b3f-9484-44db-baff-17677e6d715b"
docker compose logs 2>&1 | grep "$EID"
```

---

## 3. Which service logs to check

Use the **order status** and **saga step** as your compass. Check the service that should have acted next.

### Saga flow → log ownership

```text
POST /orders
    │
    ▼
order-service          OrderCreated written to outbox
    │                  logs: INVENTORY_REQUESTED, published (OrderCreated)
    ▼
inventory-service    consumes OrderCreated
    │                  logs: received, reserved OR rejected, published
    ▼
order-service          consumes InventoryReserved / InventoryRejected
    │                  logs: received, processed, CONFIRMED or FAILED, published
    ▼
notification-service   consumes OrderConfirmed / OrderFailed
                       logs: received, processed, sent
```

### By order status

| Order `status` | Stuck after… | Check logs in | Also check |
|----------------|--------------|---------------|------------|
| `INVENTORY_REQUESTED` | `Order created` but no `published` | **order-service** | `GET :3001/metrics` → `outbox.unpublished_count` |
| `INVENTORY_REQUESTED` | `OrderCreated` published, no inventory action | **inventory-service** | `inventory-service.events` queue depth |
| `INVENTORY_REQUESTED` | inventory `reserved` but order not `CONFIRMED` | **order-service** | `order-service.events` queue depth |
| `CONFIRMED` | no notification | **notification-service** | `notification-service.events` queue depth |
| `FAILED` | no SMS notification | **notification-service** | same as above |

### Log `status` field reference

These values appear in structured JSON logs (`shared/src/structured-logger.ts`, `shared/src/event-consumer.ts`, `shared/src/outbox.service.ts`):

| `status` | Meaning | Typical service |
|----------|---------|-----------------|
| `INVENTORY_REQUESTED` | Saga started, order saved | order-service |
| `published` | Outbox row sent to RabbitMQ | order-service, inventory-service |
| `rabbitmq_down` | Outbox poller could not connect | any publisher |
| `backpressure` | RabbitMQ channel buffer full | any publisher |
| `received` | Message pulled from main queue | all consumers |
| `processed` | Handler succeeded, `processed_events` recorded | all consumers |
| `failed` | Handler threw | all consumers |
| `retry` | Sent to retry queue | all consumers |
| `retry_wait` | Retry dispatcher sleeping (backoff) | all consumers |
| `dlq` | Exhausted retries, moved to DLQ | all consumers |
| `idempotent_skip` | Duplicate `eventId`, handler skipped | all consumers |
| `reserved` / `rejected` | Inventory business outcome | inventory-service |
| `CONFIRMED` / `FAILED` | Saga terminal step in order DB | order-service |
| `sent` | Notification recorded | notification-service |

### Business-logic messages (not from the generic consumer)

| Message | Service |
|---------|---------|
| "Order created — saga started" | order-service |
| "Saga step: order confirmed" | order-service |
| "Saga step: order failed" | order-service |
| "Inventory reserved" | inventory-service |
| "Inventory rejected" | inventory-service |
| "Duplicate OrderCreated — reservation exists, re-emitting reserved" | inventory-service |
| "Notification sent" | notification-service |

---

## 4. Metrics: queue backlog and consumer health

Each service exposes `GET /metrics`. Queue depths come from `channel.checkQueue()` (`shared/src/event-consumer.ts`).

```bash
curl -s http://localhost:3001/metrics | jq .
curl -s http://localhost:3002/metrics | jq .
curl -s http://localhost:3003/metrics | jq .
```

### Queue depth fields

| Field | Queue name | What it means |
|-------|------------|---------------|
| `queues.main` | `*-service.events` | Messages waiting for the consumer |
| `queues.retry` | `*-service.events.retry` | Failed messages in backoff |
| `queues.dlq` | `*-service.events.dlq` | Poison messages after max retries |

Full queue names (`shared/src/rabbitmq-topology.ts`):

| Service | Main | Retry | DLQ |
|---------|------|-------|-----|
| order-service | `order-service.events` | `order-service.events.retry` | `order-service.events.dlq` |
| inventory-service | `inventory-service.events` | `inventory-service.events.retry` | `inventory-service.events.dlq` |
| notification-service | `notification-service.events` | `notification-service.events.retry` | `notification-service.events.dlq` |

**Rule of thumb:** if `queues.main > 0` and not draining, the consumer is down, slow, or failing.

### Outbox fields (publishers only)

| Field | Service | Meaning |
|-------|---------|---------|
| `outbox.unpublished_count` | order-service, inventory-service | Rows in `outbox` where `published_at IS NULL` |
| `outbox.backlog` | order-service only | Same count via `OutboxService.getBacklogCount()` |

Notification-service has **no outbox** — it only consumes.

If `outbox.unpublished_count > 0` and all queue depths are `0`, the event has **not left Postgres yet** (broker down, publisher error, or backpressure).

### Consumer counters (in-process, since service start)

| Field | Meaning |
|-------|---------|
| `consumer.processed_events` | Successful handler completions |
| `consumer.failed_events` | Handler exceptions |
| `consumer.retries` | Times routed to retry queue |
| `consumer.dlq_count` | Times moved to DLQ |
| `consumer.idempotent_skips` | Duplicate `eventId` deliveries ignored |
| `consumer.average_processing_time_ms` | Rolling average handler duration |

### Useful one-liners

```bash
# All queue depths at once
for port in 3001 3002 3003; do
  echo "=== :$port ==="
  curl -s "http://localhost:$port/metrics" | jq '{service, queues, outbox}'
done

# Is anything in a DLQ?
for port in 3001 3002 3003; do
  curl -s "http://localhost:$port/metrics" | jq -r '"\(.service) dlq=\(.queues.dlq)"'
done
```

### Database hints in metrics

| Field | Service | Use |
|-------|---------|-----|
| `database.orders_by_status` | order-service | How many orders per status |
| `database.inventory` | inventory-service | Current stock levels |
| `database.reservations` | inventory-service | Reservation count |
| `database.notifications` | notification-service | Recent notification rows |

---

## 5. RabbitMQ Management UI

Open http://localhost:15672 and log in with `guest` / `guest`.

### Queues tab (most useful)

1. Click **Queues and Streams**.
2. Find the queue (e.g. `inventory-service.events`).
3. Inspect:
   - **Ready** — messages waiting for a consumer (maps to `queues.main`).
   - **Unacked** — delivered but not ACKed (consumer is processing or crashed mid-handler).
   - **Incoming / Deliver / Ack rates** — is work flowing?

Repeat for `.retry` and `.dlq` suffix queues.

### Get messages (peek without consuming permanently)

1. Open a queue → **Get messages**.
2. Set **Ack Mode** to `Nack message requeue true` if you only want to inspect.
3. Look at the JSON body for `correlationId`, `eventType`, `eventId`.
4. Check **headers** for `x-retry-count`, `x-original-routing-key`, `x-dead-letter-reason`.

### Exchanges tab

| Exchange | Type | Role |
|----------|------|------|
| `learning.events` | topic | Main event bus |
| `learning.retry` | topic | Retry dispatcher input |
| `learning.dlx` | topic | Dead-letter routing |

Bindings (from `shared/src/rabbitmq-topology.ts`):

| Queue | Binds to `learning.events` with routing key |
|-------|---------------------------------------------|
| `inventory-service.events` | `order.created` |
| `order-service.events` | `inventory.reserved`, `inventory.rejected` |
| `notification-service.events` | `order.confirmed`, `order.failed` |

### Connections / Channels

If queues grow but **Consumers** shows `0` for a queue, the service container is stopped or failed to connect. Check `docker compose ps` and service logs for connection errors.

---

## 6. Where is my event stuck?

Work through this checklist in order. An event is in **exactly one** primary location at a time (outbox row, main queue, retry queue, or DLQ).

```text
                    ┌─────────────────────────────────────┐
                    │  1. Outbox (Postgres)               │
                    │  published_at IS NULL               │
                    │  → metrics.outbox.unpublished_count │
                    └──────────────┬──────────────────────┘
                                   │ outbox poller (every 500ms)
                                   ▼
                    ┌─────────────────────────────────────┐
                    │  2. Main queue (*-service.events)   │
                    │  → metrics.queues.main              │
                    │  → RabbitMQ UI "Ready"              │
                    └──────────────┬──────────────────────┘
                                   │ consumer handler
                          ┌────────┴────────┐
                          │ success         │ failure (retryable)
                          ▼                 ▼
               processed_events      ┌──────────────────────┐
               + ACK                 │ 3. Retry queue     │
                                      │ *.events.retry     │
                                      │ → queues.retry     │
                                      └─────────┬──────────┘
                                                │ backoff + republish
                                       ┌────────┴────────┐
                                       │ recovered       │ max retries
                                       ▼                 ▼
                              back to main queue   ┌─────────────┐
                                                   │ 4. DLQ      │
                                                   │ *.events.dlq│
                                                   │ → queues.dlq│
                                                   └─────────────┘
```

### Decision table

| Symptom | `outbox` > 0 | `queues.main` > 0 | `queues.retry` > 0 | `queues.dlq` > 0 | Verdict |
|---------|:---:|:---:|:---:|:---:|---------|
| A | ✓ | — | — | — | **Stuck in outbox** — RabbitMQ down or publisher failing |
| B | — | ✓ | — | — | **Stuck in main queue** — consumer down, slow, or failing every attempt |
| C | — | — | ✓ | — | **In retry backoff** — transient failures; wait or check `retry_wait` logs |
| D | — | — | — | ✓ | **In DLQ** — poison message; needs manual fix or discard |
| E | — | high Unacked in UI | — | — | **Consumer processing or crashed mid-handler** |

### SQL: confirm outbox state (order-service example)

```bash
docker compose exec postgres-order \
  psql -U postgres -d order_db -c \
  "SELECT id, event_type, correlation_id, created_at, published_at
   FROM outbox ORDER BY created_at DESC LIMIT 10;"
```

Unpublished rows have `published_at` = NULL. Match `correlation_id` to your trace ID.

Inventory-service has the same `outbox` table in `inventory_db` (port 5434).

### Which service's queues to inspect per event

| Event | After publish, message waits in |
|-------|--------------------------------|
| `OrderCreated` | `inventory-service.events` (+ inventory metrics) |
| `InventoryReserved` / `InventoryRejected` | `order-service.events` (+ order metrics) |
| `OrderConfirmed` / `OrderFailed` | `notification-service.events` (+ notification metrics) |

---

## 7. Common symptoms and diagnosis

### Order stuck at `INVENTORY_REQUESTED`

| Check | Command / where | If positive → cause |
|-------|-----------------|---------------------|
| Outbox backlog | `curl -s :3001/metrics \| jq .outbox` | `unpublished_count > 0` → **RabbitMQ down** or publisher error. Look for `rabbitmq_down` in order-service logs. |
| Inventory queue | `curl -s :3002/metrics \| jq .queues.main` | `main > 0` → **inventory-service down or slow**. Start it: `docker compose start inventory-service`. |
| Inventory consumer errors | `docker compose logs inventory-service \| grep failed` | Handler throwing → check retry/DLQ on inventory metrics. |
| Stock | `curl -s :3002/metrics \| jq .database.inventory` | Stock < quantity → business rejection path (`InventoryRejected`), not a crash. |

**Recovery:** `docker compose start rabbitmq` (outbox) or `docker compose start inventory-service` (queue).

---

### Order reaches `CONFIRMED` but no notification

| Check | Where | Cause |
|-------|-------|-------|
| `queues.main` on :3003 | notification metrics | notification-service down |
| `outbox.unpublished_count` on :3001 | order metrics | `OrderConfirmed` not published yet |
| `retry` / `dlq` on :3003 | notification metrics | notification handler failing |
| Logs with `correlationId` | notification-service | `received` without `sent` → handler error or delay (`NOTIFICATION_DELAY_MS`, default 500ms) |

---

### `consumer.retries` climbing, order never completes

1. Grep logs for `status: "failed"` and `status: "retry"` with your `correlationId`.
2. Check `queues.retry` on the failing service's metrics.
3. Look for `retry_wait` logs with `backoffMs` (exponential: `RABBITMQ_BACKOFF_BASE_MS × 2^(attempt-1)`, default base 1000ms).
4. After `RABBITMQ_MAX_RETRIES` (default 3), message lands in DLQ — `queues.dlq` increases, logs show `status: "dlq"`.

**Reproduce:** `./scripts/experiments/05-enable-random-failures.sh`

---

### `consumer.idempotent_skips` increasing, order looks fine

Duplicate delivery of the same `eventId`. Expected under at-least-once messaging.

**Reproduce:** `./scripts/experiments/03-duplicate-events.sh`

---

### Orders accepted but nothing moves (RabbitMQ stopped before publish)

- `POST /orders` returns 201.
- Order status `INVENTORY_REQUESTED`.
- `outbox.unpublished_count` grows on order-service.
- Logs: `Outbox publish skipped — RabbitMQ unavailable`, `status: "rabbitmq_down"`.

**Recovery:** `docker compose start rabbitmq` — outbox drains within ~500ms per poll cycle.

**Reproduce:** `./scripts/experiments/02-rabbitmq-down.sh`

---

### Long delay between `INVENTORY_REQUESTED` and `CONFIRMED`

Not a failure — **eventual consistency**. Consumer is slow or artificial delay is enabled.

| Check | Signal |
|-------|--------|
| `queues.main` growing | Backlog building (`04-slow-consumer.sh`) |
| `ARTIFICIAL_CONSUMER_DELAY_MS` | Set in docker-compose / experiment script |
| `average_processing_time_ms` | High on inventory metrics |

---

### Message in DLQ — what now?

1. Confirm: `curl -s :3002/metrics | jq '.queues.dlq, .consumer.dlq_count'`
2. RabbitMQ UI → `inventory-service.events.dlq` → **Get messages**.
3. Read `x-dead-letter-reason` header and body `correlationId`.
4. Fix root cause (DB down, bad payload, bug).
5. For lab recovery: purge the DLQ in the UI or restart with a clean broker volume. Production systems often use a **DLQ replay tool** (not included here).

---

### Duplicate HTTP `POST /orders` (same `Idempotency-Key`)

Not a queue issue. Second response has `idempotentReplay: true` and the same `orderId`. Grep logs — you should see one saga start, not two.

---

## 8. Experiment scripts

Each script in `scripts/experiments/` pairs with a debugging pattern:

| Script | What breaks | What to watch |
|--------|-------------|---------------|
| `01-inventory-down.sh` | inventory-service | `inventory-service.events` depth; order stays `INVENTORY_REQUESTED` |
| `02-rabbitmq-down.sh` | rabbitmq | `outbox.unpublished_count` on order-service |
| `03-duplicate-events.sh` | — (injects dupes) | `idempotent_skips` on inventory metrics |
| `04-slow-consumer.sh` | artificial delay | gap in logs between services; `queues.main` |
| `05-enable-random-failures.sh` | 30% handler throw | `retry`, `retry_wait`, `dlq` in logs and metrics |

### Minimal debugging workflow (cheat sheet)

```bash
# 1. Create with trace ID
CID="debug-$(date +%s)"
curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H "x-correlation-id: $CID" \
  -d '{"productId":1,"quantity":1}' | jq .

# 2. Order state
curl -s http://localhost:3001/orders/1 | jq '{status, correlation_id, saga}'

# 3. Queue + outbox snapshot
for p in 3001 3002 3003; do curl -s localhost:$p/metrics | jq "{service, queues, outbox}"; done

# 4. Log trace
docker compose logs 2>&1 | grep "$CID"
```

---

## Code map

| Concern | File |
|---------|------|
| Correlation ID middleware | `shared/src/correlation.middleware.ts` |
| Structured logging | `shared/src/structured-logger.ts` |
| Metrics controllers | `services/*/src/metrics.controller.ts` |
| Queue depth helper | `shared/src/event-consumer.ts` → `getQueueDepth` |
| Consumer metrics | `shared/src/consumer-metrics.ts` |
| Outbox publisher | `shared/src/outbox.service.ts` |
| Retry / DLQ logic | `shared/src/event-consumer.ts` |
| Queue names & bindings | `shared/src/rabbitmq-topology.ts` |
