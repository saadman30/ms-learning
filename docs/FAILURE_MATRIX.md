# Failure Matrix

This document answers the question interviewers love: **"What breaks, what happens, and what protects you?"**

Each row maps to a real failure mode in this lab, the observable outcome, and the design pattern that makes the system recoverable. The scripts in `scripts/experiments/` reproduce most of these scenarios on a running stack.

For the full saga walkthrough, see [SAGA_GUIDE.md](./SAGA_GUIDE.md). For RabbitMQ topology and consumer mechanics, see [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md).

---

## Table of contents

1. [Quick reference matrix](#quick-reference-matrix)
2. [How to read this document](#how-to-read-this-document)
3. [Failure deep dives](#failure-deep-dives)
4. [Design patterns glossary](#design-patterns-glossary)
5. [Experiment scripts](#experiment-scripts)
6. [What to say in an interview](#what-to-say-in-an-interview)

---

## Quick reference matrix

| Failure | What happens | Protection | Experiment |
|---------|--------------|------------|------------|
| **RabbitMQ down after order saved** | `POST /orders` returns 201; order row and outbox row commit; `published_at` stays `NULL`; saga stuck at `INVENTORY_REQUESTED` | **Transactional outbox** — publish is decoupled from the HTTP transaction | [`02-rabbitmq-down.sh`](../scripts/experiments/02-rabbitmq-down.sh) |
| **Inventory service down** | `OrderCreated` is published (or queued in outbox first); message waits in `inventory-service.events`; no stock change; order stays `INVENTORY_REQUESTED` | **Durable queue** — messages survive broker restart; consumer catches up on restart | [`01-inventory-down.sh`](../scripts/experiments/01-inventory-down.sh) |
| **Duplicate message delivered** (same `eventId`) | Handler is skipped; message ACKed; `idempotent_skips` metric increases; no double side effect | **`processed_events`** table — consumer idempotency before handler runs | [`03-duplicate-events.sh`](../scripts/experiments/03-duplicate-events.sh) |
| **Handler throws** (transient error) | Message routed to retry queue; exponential backoff; republished to main exchange; after `RABBITMQ_MAX_RETRIES` (default 3) → DLQ | **Retry queue + DLQ** — automatic recovery vs. poison-message quarantine | [`05-enable-random-failures.sh`](../scripts/experiments/05-enable-random-failures.sh) |
| **Same order request sent twice** (HTTP retry) | Second `POST` returns the same `orderId` with `idempotentReplay: true`; one saga instance | **`Idempotency-Key` header** + `idempotency_keys` table | Manual (see below) |
| **Low stock** | Inventory emits `InventoryRejected`; order-service moves saga to `FAILED`; `OrderFailed` → notification | **`InventoryRejected` saga branch** — explicit business failure, not a crash | Manual (see below) |
| **Slow consumer** | Order accepted immediately; long gap before `CONFIRMED`; queue depth grows under load | **Eventual consistency** — correct outcome, higher latency | [`04-slow-consumer.sh`](../scripts/experiments/04-slow-consumer.sh) |
| **Duplicate `OrderCreated`** (different `eventId`, same `orderId`) | Reservation already exists; stock not decremented again; `InventoryReserved` re-emitted | **Business-key idempotency** — `reservations.order_id` UNIQUE | Covered by exp 3 + saga replay |
| **Orchestrator sees duplicate terminal event** | `handleInventoryReserved` / `handleInventoryRejected` no-op if status already `CONFIRMED` / `FAILED` | **State idempotency** — guard on current order status | Automatic on redelivery |
| **Inventory DB down** | Consumer throws; retries; queue grows; no reservation until DB returns | **Retries + durable queue** | Manual: `docker compose stop postgres-inventory` |
| **Notification service down** | Order already `CONFIRMED`; `OrderConfirmed` waits in queue; email delayed, not rolled back | **Side effect decoupled from saga core** — notification is fan-out, not a saga step | — |

---

## How to read this document

Three layers of protection stack in this lab:

```
HTTP edge          →  Idempotency-Key (one order per client intent)
Message consumer   →  processed_events (one handler run per eventId)
Business logic     →  reservations.order_id, order status guards (one outcome per order)
```

Publishing is never done inline inside the HTTP handler. The order is saved and the outbox row is written in **one database transaction**. A background poller (`OutboxService`) publishes to RabbitMQ after commit. That split is what makes "RabbitMQ down" safe instead of catastrophic.

Delivery is **at-least-once**. Duplicates and redeliveries are expected. Every protection column in the matrix exists because the broker does not guarantee exactly-once.

---

## Failure deep dives

### RabbitMQ down after order saved

**Trigger:** `docker compose stop rabbitmq`, then `POST /orders`.

**Outcome:**

1. Order insert, saga_state insert, and outbox insert all commit in one transaction.
2. Order status becomes `INVENTORY_REQUESTED`.
3. Outbox publisher cannot connect; logs `rabbitmq_down`; `outbox.unpublished_count` grows.
4. No cross-service progress until RabbitMQ is back.

**Pattern — Transactional outbox:**

Write the event to an `outbox` table in the **same** transaction as your domain write. A separate process publishes and marks `published_at`. If the broker is down, you lose availability of the *message*, not consistency of the *intent*.

```text
BEGIN → INSERT orders → INSERT outbox → COMMIT
              ↓ (async, every OUTBOX_POLL_INTERVAL_MS)
        publish to RabbitMQ → UPDATE outbox.published_at
```

**Recovery:** `docker compose start rabbitmq` — backlog drains automatically.

**Code:** `shared/src/outbox.service.ts`, `services/order-service/src/orders.service.ts`

---

### Inventory service down

**Trigger:** `docker compose stop inventory-service`, create orders.

**Outcome:**

1. Orders are accepted (201).
2. Outbox publisher sends `OrderCreated` to RabbitMQ.
3. Messages accumulate in `inventory-service.events` (visible in management UI `:15672` or `GET /metrics` on inventory-service).
4. Stock unchanged; orders remain `INVENTORY_REQUESTED`.

**Pattern — Durable queue + asynchronous processing:**

Queues are declared with `durable: true` and messages use `persistent: true`. The broker holds work until a consumer is available. The API does not block on inventory.

**Recovery:** `docker compose start inventory-service` — consumer drains the queue; saga completes.

**Code:** `shared/src/rabbitmq-topology.ts`

---

### Duplicate message delivered (same `eventId`)

**Trigger:** `./scripts/experiments/03-duplicate-events.sh` — publishes the same `OrderCreated` three times with identical `eventId`.

**Outcome:**

1. First delivery: handler runs, row inserted into `processed_events`, message ACKed.
2. Second and third: `isEventProcessed()` returns true → skip handler → ACK.
3. `consumer.idempotent_skips` ≥ 2 on inventory metrics.
4. Stock decremented once.

**Pattern — Consumer idempotency (`processed_events`):**

Check dedup **before** side effects. Record `event_id` only after successful handler completion (same transaction as business writes where possible).

```text
receive → SELECT processed_events → already done? ACK & skip
        → run handler → INSERT processed_events → ACK
```

**Code:** `shared/src/event-consumer.ts`

---

### Handler throws (transient failure)

**Trigger:** `./scripts/experiments/05-enable-random-failures.sh` sets `SIMULATE_RANDOM_FAILURE=true` (30% throw rate).

**Outcome:**

1. Handler throws before `processed_events` insert.
2. Message published to `inventory-service.events.retry` with incremented `x-retry-count`.
3. Retry dispatcher sleeps `RABBITMQ_BACKOFF_BASE_MS × 2^(attempt-1)` (default base 1000ms).
4. Republished to main exchange with original routing key.
5. After `RABBITMQ_MAX_RETRIES` (default 3) failures → `inventory-service.events.dlq`.

**Pattern — Retry queue + dead-letter queue (DLQ):**

| Stage | Purpose |
|-------|---------|
| Retry queue | Absorb transient failures with backoff |
| DLQ | Quarantine poison messages for manual inspection |

Retries happen **without** re-entering the main queue immediately (avoids hot-looping a failing consumer). DLQ is the escape hatch when automation cannot fix the message.

**Code:** `shared/src/event-consumer.ts`, `shared/src/rabbitmq-topology.ts`

---

### Same order request sent twice (`Idempotency-Key`)

**Trigger:** Two `POST /orders` with the same `Idempotency-Key` header.

```bash
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-same-order' \
  -d '{"productId":1,"quantity":1}'

# Repeat — same key
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-same-order' \
  -d '{"productId":1,"quantity":1}'
```

**Outcome:**

1. First request: new order row, new saga, outbox `OrderCreated`.
2. Second request: lookup in `idempotency_keys` → returns existing `orderId` and `status` with `idempotentReplay: true`.
3. No second saga, no duplicate `OrderCreated`.

**Pattern — HTTP idempotency:**

Clients retry on timeouts and `5xx`. Without a server-side idempotency key, every retry starts a new saga. The key maps client intent → one `order_id` (unique constraint on `idempotency_keys.key`).

**Code:** `services/order-service/src/orders.service.ts`, `services/order-service/src/orders.controller.ts`

---

### Low stock

**Trigger:** Order quantity greater than available stock.

```bash
# Drain stock first (optional)
curl -X POST http://localhost:3002/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":0}'

curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: low-stock-demo' \
  -d '{"productId":1,"quantity":5}'
```

**Outcome:**

1. Inventory locks row, compares `stock < quantity`.
2. No reservation; no stock decrement.
3. `InventoryRejected` written to outbox with reason (e.g. `Insufficient stock: have 0, need 5`).
4. Order-service sets status `FAILED`, saga `current_step = FAILED`.
5. `OrderFailed` → notification-service sends failure notification.

**Pattern — Explicit saga failure branch:**

Business rule violations are **not** exceptions that crash the consumer. They are domain events (`InventoryRejected`) that drive the orchestrator to a terminal `FAILED` state. This is distinct from infrastructure failure (retry/DLQ).

**Code:** `services/inventory-service/src/inventory.service.ts` (`publishRejected`), `services/order-service/src/orders.service.ts` (`handleInventoryRejected`)

---

### Slow consumer

**Trigger:** `./scripts/experiments/04-slow-consumer.sh` — `ARTIFICIAL_CONSUMER_DELAY_MS=10000`.

**Outcome:**

1. `POST /orders` returns immediately with `INVENTORY_REQUESTED`.
2. `GET /orders/:id` shows `INVENTORY_REQUESTED` for 10+ seconds.
3. Queue may show backlog under concurrent load.
4. Eventually `CONFIRMED` (or `FAILED`).

**Pattern — Eventual consistency:**

`201 Created` means the orchestrator **accepted** work, not that the saga finished. UIs should poll `GET /orders/:id` or subscribe to notifications. Latency is a trade-off of async boundaries, not a bug.

---

### Duplicate `OrderCreated` (different `eventId`, same `orderId`)

**Trigger:** Rare in normal flow; can happen if outbox republishes or a new emission targets an existing order (e.g. manual replay).

**Outcome:**

1. `processed_events` does **not** dedup (different `eventId`).
2. Inventory finds existing row in `reservations` for `order_id`.
3. Stock is **not** decremented again.
4. `InventoryReserved` is re-emitted so the saga can still reach `CONFIRMED`.

**Pattern — Business-key idempotency:**

`eventId` dedup is necessary but not sufficient. Side effects keyed on **business identifiers** (`orderId`) need their own guards (`reservations.order_id UNIQUE`, status checks on the orchestrator).

**Code:** `services/inventory-service/src/inventory.service.ts` (lines 33–61)

---

### Notification failure (order already confirmed)

**Trigger:** Stop notification-service or notification DB while orders complete.

**Outcome:**

1. Order reaches `CONFIRMED` in `order_db` — saga core is done.
2. `OrderConfirmed` waits in `notification-service.events` or retries/DLQ.
3. Email/SMS is delayed; order is **not** rolled back.

**Pattern — Non-critical side effects outside the saga:**

Rolling back a confirmed order because email failed would couple core business state to a best-effort side effect. Production systems retry notifications, alert on DLQ, and keep the order confirmed.

---

## Design patterns glossary

| Pattern | One-line definition | Where in this lab |
|---------|---------------------|-------------------|
| **Transactional outbox** | Persist "intent to publish" in the same DB transaction as domain data | `outbox` table + `OutboxService` |
| **Durable queue** | Broker persists messages until consumed | `assertQueue({ durable: true })`, `persistent: true` |
| **Consumer idempotency** | Dedup by `eventId` before handler side effects | `processed_events` |
| **HTTP idempotency** | Dedup client retries at the API | `Idempotency-Key` → `idempotency_keys` |
| **Business-key idempotency** | Dedup by domain key (`orderId`) inside handler | `reservations.order_id` |
| **State idempotency** | Skip transition if already in terminal state | `if (status === 'CONFIRMED') return` |
| **Retry + backoff** | Transient failures get delayed re-attempts | `EXCHANGE_RETRY`, exponential sleep |
| **Dead-letter queue (DLQ)** | Poison messages isolated for ops | `EXCHANGE_DLX`, `*.events.dlq` |
| **Saga orchestration** | Local transactions + events coordinate long-running flow | `orders.service.ts`, `saga_state` |
| **Eventual consistency** | System becomes correct after messages flow | Status lags behind HTTP response |

---

## Experiment scripts

Prerequisites: `docker compose up --build` (or stack already running).

| Script | What it does | Key observation |
|--------|--------------|-----------------|
| [`01-inventory-down.sh`](../scripts/experiments/01-inventory-down.sh) | Stops inventory; creates 5 orders | Queue depth grows; orders `INVENTORY_REQUESTED` |
| [`02-rabbitmq-down.sh`](../scripts/experiments/02-rabbitmq-down.sh) | Stops RabbitMQ; creates 1 order | `outbox.unpublished_count` > 0 |
| [`03-duplicate-events.sh`](../scripts/experiments/03-duplicate-events.sh) | Publishes same event 3× | `idempotent_skips` ≥ 2 |
| [`04-slow-consumer.sh`](../scripts/experiments/04-slow-consumer.sh) | 10s artificial delay per message | Poll until `CONFIRMED` |
| [`05-enable-random-failures.sh`](../scripts/experiments/05-enable-random-failures.sh) | 30% random throws | Retries in logs; possible DLQ |

**Metrics endpoints:**

```bash
curl -s http://localhost:3001/metrics | jq '{outbox,orders:.database.orders_by_status}'
curl -s http://localhost:3002/metrics | jq '{queues,consumer}'
curl -s http://localhost:3003/metrics | jq '{queues,consumer}'
```

**RabbitMQ UI:** [http://localhost:15672](http://localhost:15672) (`guest` / `guest`)

**Happy path baseline:** `./scripts/e2e-microservices.sh`

---

## What to say in an interview

Use this framing:

1. **"We assume at-least-once delivery."** — Therefore idempotency is mandatory at HTTP, message, and business-key layers.
2. **"We never publish inside the HTTP transaction."** — Outbox gives us atomicity between DB state and publish intent.
3. **"Infrastructure failure ≠ business failure."** — Retries/DLQ for crashes; `InventoryRejected` for rule violations.
4. **"201 is not done."** — Saga completion is `CONFIRMED` or `FAILED`; the client must tolerate eventual consistency.
5. **"DLQ is an ops signal, not a silent drop."** — Something needs human or tooling attention after max retries.

The matrix above is the cheat sheet; the experiments prove each row on a real running system.

---

## Related docs

- [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — Full Phase 3 walkthrough and failure experiments section
- [SAGA_GUIDE.md](./SAGA_GUIDE.md) — Saga state machine, compensation, idempotency layers
- [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) — Topology, retries, DLQ flow diagrams
- [EVENT_CONTRACTS.md](./EVENT_CONTRACTS.md) — Event payloads and idempotency keys per event type
- [MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md) — Condensed architecture reference
