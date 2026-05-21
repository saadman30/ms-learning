# Phase 3 — Complete guide: event-driven microservices

This is the main learning document for **Phase 3**. It explains *why* the system is shaped this way, *what* happens on a single order from HTTP to notification, and *how* to read the code, run experiments, and debug distributed behavior.

If you already know Phase 1 (sync) and Phase 2 (async monolith + BullMQ), start with [Evolution: why Phase 3 exists](#evolution-why-phase-3-exists). If you want a shorter reference, see [MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md).

---

## Table of contents

1. [Evolution: why Phase 3 exists](#evolution-why-phase-3-exists)
2. [Mental model](#mental-model)
3. [Infrastructure map](#infrastructure-map)
4. [The cast of characters](#the-cast-of-characters)
5. [End-to-end happy path (step by step)](#end-to-end-happy-path-step-by-step)
6. [Event catalog](#event-catalog)
7. [Saga orchestration](#saga-orchestration)
8. [Service deep dives](#service-deep-dives)
9. [RabbitMQ design](#rabbitmq-design)
10. [Outbox pattern](#outbox-pattern)
11. [Idempotency (three layers)](#idempotency-three-layers)
12. [Retries and dead-letter queue](#retries-and-dead-letter-queue)
13. [Eventual consistency](#eventual-consistency)
14. [Observability](#observability)
15. [Failure experiments](#failure-experiments)
16. [Code map: where to read what](#code-map-where-to-read-what)
17. [Running locally](#running-locally)
18. [Phase comparison cheat sheet](#phase-comparison-cheat-sheet)
19. [Common misconceptions](#common-misconceptions)

---

## Evolution: why Phase 3 exists

| Phase | You learn… |
|-------|------------|
| **1 — Sync monolith** | Transactions and row locks (`FOR UPDATE`) keep data correct in one database. |
| **2 — Async monolith** | Queues decouple *request latency* from *processing latency*; retries need idempotent workers. |
| **3 — Microservices** | **No shared database**; coordination moves to **messages**, **sagas**, and **idempotent consumers**. |

Phase 2 still had one PostgreSQL: the API and worker could participate in the same transactional worldview. Phase 3 removes that comfort:

- Order service **does not** know current stock.
- Inventory service **does not** know order UI state.
- Nothing can `BEGIN` a transaction across both DBs.

So you practice what production distributed systems actually do: **eventual consistency**, **at-least-once delivery**, **outbox**, **DLQ**, and **correlation IDs**.

---

## Mental model

Think in **four layers**, not one “app”:

```
┌─────────────────────────────────────────────────────────────┐
│  HTTP edge (order-service only)                              │
│  Fast accept → return INVENTORY_REQUESTED                  │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│  Local truth (each service's PostgreSQL)                      │
│  orders / inventory / notifications — never shared            │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│  Outbox (same DB as local truth)                            │
│  "I intend to tell the world X" — published asynchronously  │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│  RabbitMQ (the only wire between services)                    │
│  Events may duplicate, arrive late, or fail                 │
└─────────────────────────────────────────────────────────────┘
```

**Golden rules for Phase 3:**

1. Services talk **only** via RabbitMQ (no HTTP calls service-to-service in this lab).
2. Every consumer must be **idempotent** (`eventId` dedup).
3. Publishing after DB commit uses the **outbox**, not “publish then save.”
4. **Failure is normal** — retries, backlog, and DLQ are first-class states.
5. The client sees **eventual consistency** — status changes after messages flow.

---

## Infrastructure map

Docker Compose file: `docker-compose.microservices.yml`

```
                    ┌──────────────┐
                    │   Client     │
                    └──────┬───────┘
                           │ HTTP :3001
                    ┌──────▼───────┐      ┌─────────────────┐
                    │ order-service│      │ postgres-order  │
                    │    :3001     │◄────►│   (order_db)    │
                    └──────┬───────┘      └─────────────────┘
                           │
              ┌────────────┼────────────┐
              │ publish / consume       │
              ▼                         │
       ┌─────────────┐                  │
       │  RabbitMQ   │                  │
       │ :5672/:15672│                  │
       └──────┬──────┘                  │
              │                         │
    ┌─────────┴─────────┐               │
    ▼                   ▼               │
┌───────────────┐ ┌──────────────────┐  │
│inventory-svc  │ │notification-svc│  │
│    :3002      │ │      :3003       │  │
└───────┬───────┘ └────────┬─────────┘  │
        ▼                  ▼            │
┌───────────────┐ ┌──────────────────┐  │
│postgres-invent│ │postgres-notificat│  │
│(inventory_db) │ │(notification_db) │  │
└───────────────┘ └──────────────────┘  │
```

| Process | Port | Database | Host port (DB) |
|---------|------|----------|----------------|
| order-service | 3001 | `order_db` | 5433 |
| inventory-service | 3002 | `inventory_db` | 5434 |
| notification-service | 3003 | `notification_db` | 5435 |
| RabbitMQ AMQP | 5672 | — | 5672 |
| RabbitMQ UI | 15672 | — | 15672 (guest/guest) |

---

## The cast of characters

| Component | File(s) | Role |
|-----------|---------|------|
| **Order API** | `services/order-service/src/orders.controller.ts` | `POST /orders`, `GET /orders/:id` |
| **Saga logic** | `services/order-service/src/orders.service.ts` | Creates orders, reacts to inventory events |
| **Inventory consumer** | `services/inventory-service/src/inventory.service.ts` | Reserves stock on `OrderCreated` |
| **Notification consumer** | `services/notification-service/src/notification.service.ts` | Logs fake email/SMS |
| **Event contracts** | `shared/src/events.ts` | Types, routing keys, envelope |
| **RabbitMQ setup** | `shared/src/rabbitmq-topology.ts` | Exchanges, queues, bindings |
| **Outbox poller** | `shared/src/outbox.service.ts` | DB → broker relay |
| **Consumer framework** | `shared/src/event-consumer.ts` | Idempotency, retry, DLQ |
| **Correlation ID** | `shared/src/correlation.middleware.ts` | HTTP header → saga trace |

---

## End-to-end happy path (step by step)

### Prerequisites

```bash
docker compose -f docker-compose.microservices.yml up --build

# Optional: full automated check
./scripts/e2e-microservices.sh
```

Reset stock before experiments:

```bash
curl -X POST http://localhost:3002/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":100}'
```

### Step 0 — What you send

```bash
curl -i -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: guide-demo-001' \
  -H 'x-correlation-id: my-trace-001' \
  -d '{"productId":1,"quantity":2}'
```

### Step 1 — HTTP edge (order-service, ~milliseconds)

**What happens:**

1. `CorrelationMiddleware` sets `correlationId` from `x-correlation-id` (or generates UUID).
2. `OrdersService.createOrder()` runs in **one DB transaction**:
   - Insert `orders` row → status `PENDING`
   - Insert `saga_state` → step `ORDER_CREATED`
   - Build `OrderCreated` event → insert into **`outbox`** (not RabbitMQ yet)
   - Update order → `INVENTORY_REQUESTED`
   - `COMMIT`
3. HTTP returns **before** inventory runs.

**Response:**

```json
{
  "orderId": 1,
  "status": "INVENTORY_REQUESTED",
  "correlationId": "my-trace-001"
}
```

**Important:** Stock in inventory DB is still **100**. The client only knows “we accepted work.”

**Verify order DB:**

```bash
docker compose -f docker-compose.microservices.yml exec postgres-order \
  psql -U postgres -d order_db -c \
  "SELECT id, status, correlation_id FROM orders WHERE id=1;"
```

You should see `INVENTORY_REQUESTED` and one row in `outbox` with `published_at` NULL briefly.

### Step 2 — Outbox publisher (order-service background, ~500ms poll)

`OutboxService` polls `outbox WHERE published_at IS NULL` and publishes to exchange `learning.events` with routing key `order.created`.

**Log to look for:**

```json
{"message":"Event published from outbox","eventType":"OrderCreated","status":"published",...}
```

**Verify:** `published_at` gets set on the outbox row.

### Step 3 — Inventory consumes `OrderCreated`

Message lands in queue `inventory-service.events` (bound to `order.created`).

**Handler flow** (`inventory.service.ts`):

1. Check `processed_events` for `eventId` → skip if duplicate.
2. Optional: `ARTIFICIAL_CONSUMER_DELAY_MS` sleep.
3. Optional: `SIMULATE_RANDOM_FAILURE` → 30% throw (retry lab).
4. `BEGIN` transaction.
5. If reservation already exists for `order_id` → re-emit `InventoryReserved` (business-key idempotency).
6. `SELECT stock FROM inventory WHERE id = $1 FOR UPDATE`
7. If insufficient stock → outbox `InventoryRejected` → `COMMIT`.
8. Else decrement stock, insert `reservations`, outbox `InventoryReserved` → `COMMIT`.
9. Mark `processed_events`, ACK message.

**Inventory DB after success:** `stock = 98`, one row in `reservations`.

### Step 4 — Order service consumes `InventoryReserved`

Queue `order-service.events` receives routing key `inventory.reserved`.

**Saga step** (`orders.service.ts` → `handleInventoryReserved`):

1. `FOR UPDATE` on order row.
2. If already `CONFIRMED` → exit (state idempotency).
3. Set status `CONFIRMED`, update `saga_state`.
4. Insert `OrderConfirmed` into **outbox** (same transaction).
5. `COMMIT`.

Outbox publisher then emits `order.confirmed`.

### Step 5 — Notification consumes `OrderConfirmed`

Queue `notification-service.events` bound to `order.confirmed` and `order.failed`.

**Handler:**

1. Idempotency check on `eventId`.
2. Sleep `NOTIFICATION_DELAY_MS` (default 500ms) — simulates slow external API.
3. Insert into `notifications` table (email channel).
4. Structured log: `"Notification sent"`.

### Timeline (typical, no artificial delays)

| Time | System state |
|------|----------------|
| T+0ms | HTTP returns `INVENTORY_REQUESTED` |
| T+50–500ms | `OrderCreated` published from outbox |
| T+100–800ms | Inventory reserves stock, publishes `InventoryReserved` |
| T+200–1200ms | Order → `CONFIRMED`, publishes `OrderConfirmed` |
| T+700–1700ms | Notification logged (includes 500ms simulated delay) |

### Poll status like a frontend would

```bash
watch -n1 'curl -s http://localhost:3001/orders/1 | jq "{id,status,saga}"'
```

```bash
# All three services at once
watch -n1 '
  echo "=== ORDER ===" && curl -s http://localhost:3001/metrics | jq "{status:.database.orders_by_status,outbox:.outbox,queue:.queues}";
  echo "=== INVENTORY ===" && curl -s http://localhost:3002/metrics | jq "{stock:.database.inventory,consumer:.consumer}";
  echo "=== NOTIFICATION ===" && curl -s http://localhost:3003/metrics | jq ".database.notifications.total"
'
```

### Failure path (insufficient stock)

Same flow until Step 3: inventory publishes `InventoryRejected` instead.

Order service sets status **`FAILED`**, outbox publishes `OrderFailed`.

Notification sends **SMS**-style log with failure reason.

---

## Event catalog

All events share the envelope in `shared/src/events.ts`:

| Field | Purpose |
|-------|---------|
| `eventId` | Unique per emission — **idempotency key for consumers** |
| `eventType` | Handler dispatch (`OrderCreated`, etc.) |
| `correlationId` | End-to-end trace across services |
| `timestamp` | ISO-8601 |
| `payload` | Service-specific body |

| eventType | Routing key | Publisher | Consumer(s) |
|-----------|-------------|-----------|-------------|
| `OrderCreated` | `order.created` | order-service | inventory-service |
| `InventoryReserved` | `inventory.reserved` | inventory-service | order-service |
| `InventoryRejected` | `inventory.rejected` | inventory-service | order-service |
| `OrderConfirmed` | `order.confirmed` | order-service | notification-service |
| `OrderFailed` | `order.failed` | order-service | notification-service |

**Example `OrderCreated` payload:**

```json
{
  "eventId": "0e231b3f-9484-44db-baff-17677e6d715b",
  "eventType": "OrderCreated",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:35.762Z",
  "payload": {
    "orderId": 1,
    "productId": 1,
    "quantity": 2
  }
}
```

---

## Saga orchestration

This lab uses a **central orchestrator**: the order service drives lifecycle based on inventory outcomes. There is no cross-DB transaction.

```
                    ┌─────────────────┐
                    │  Order Service  │
                    │  (orchestrator) │
                    └────────┬────────┘
                             │
         OrderCreated        │         InventoryReserved
              ─────────────────────────►
                             │         InventoryRejected
              ◄─────────────────────────
                             │
         OrderConfirmed      │  (on reserved)
         OrderFailed         │  (on rejected)
              ─────────────────────────► Notification Service
```

### Order status state machine

```
PENDING
   │  (same HTTP transaction)
   ▼
INVENTORY_REQUESTED ──► OrderCreated in outbox / published
   │
   ├──► CONFIRMED     (InventoryReserved consumed)
   │
   └──► FAILED        (InventoryRejected consumed)

CANCELLED — reserved for future compensation flows
```

### `saga_state` table

Stores orchestrator metadata per order:

- `current_step` — e.g. `INVENTORY_REQUESTED`, `CONFIRMED`
- `state` — JSON blob (`productId`, `quantity`, `remainingStock`, `reason`, …)

Inspect:

```bash
docker compose -f docker-compose.microservices.yml exec postgres-order \
  psql -U postgres -d order_db -c \
  "SELECT * FROM saga_state WHERE order_id=1;"
```

### What is *not* implemented (on purpose)

- **Compensating transaction** to auto-release stock on late failures (you can extend this).
- **Two-phase commit** across services (explicitly forbidden).
- Choreography-only saga (inventory does not tell notification directly).

---

## Service deep dives

### Order service (`:3001`)

**Responsibilities:** HTTP API, saga orchestration, idempotency at API layer, publish domain events via outbox.

**Schema** (`services/order-service/sql/001_schema.sql`):

| Table | Purpose |
|-------|---------|
| `orders` | Order rows and status |
| `idempotency_keys` | HTTP `Idempotency-Key` → `order_id` |
| `saga_state` | Orchestrator step + JSON state |
| `processed_events` | Consumer idempotency |
| `outbox` | Reliable publish queue |

**API:**

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/orders` | Create order, start saga |
| `GET` | `/orders/:id` | Read order + saga snapshot |
| `GET` | `/metrics` | Queues, outbox, consumer stats |

**Does NOT:** check inventory, decrement stock, or call inventory via HTTP.

### Inventory service (`:3002`)

**Responsibilities:** Stock authority for product catalog in *its* database.

**Schema** (`services/inventory-service/sql/001_schema.sql`):

| Table | Purpose |
|-------|---------|
| `inventory` | `id`, `product_name`, `stock` |
| `reservations` | One row per `order_id` (UNIQUE) |
| `processed_events` | Event idempotency |
| `outbox` | Publish reserved/rejected |

**Concurrency:** `SELECT … FOR UPDATE` on inventory row inside a transaction.

**Debug endpoint:**

```bash
POST /debug/reset-inventory  {"product_id":1,"stock":100}
```

### Notification service (`:3003`)

**Responsibilities:** Side-effect fan-out — demonstrates an independent consumer that does not feed back into the saga.

**Schema:**

| Table | Purpose |
|-------|---------|
| `notifications` | Audit log of “sent” messages |
| `processed_events` | Idempotency |

No outbox (read-only consumer in this lab).

---

## RabbitMQ design

Declared in `shared/src/rabbitmq-topology.ts` on each service startup.

### Exchanges

| Exchange | Type | Role |
|----------|------|------|
| `learning.events` | topic | Normal event routing |
| `learning.retry` | topic | Failed messages awaiting backoff |
| `learning.dlx` | topic | Dead letters after max retries |

### Queues per service

| Service | Main queue | Retry queue | DLQ |
|---------|------------|-------------|-----|
| order-service | `order-service.events` | `order-service.events.retry` | `order-service.events.dlq` |
| inventory-service | `inventory-service.events` | `inventory-service.events.retry` | `inventory-service.events.dlq` |
| notification-service | `notification-service.events` | `notification-service.events.retry` | `notification-service.events.dlq` |

### Bindings (main queue)

| Queue | Routing keys |
|-------|----------------|
| `inventory-service.events` | `order.created` |
| `order-service.events` | `inventory.reserved`, `inventory.rejected` |
| `notification-service.events` | `order.confirmed`, `order.failed` |

### RabbitMQ UI

Open http://localhost:15672 → **Queues** tab. During load or failures, watch **Ready** count grow on `inventory-service.events` or retry/DLQ queues.

---

## Outbox pattern

### Problem it solves

If you write to PostgreSQL and then publish to RabbitMQ as two separate steps, one can succeed and the other fail:

- DB committed, message never sent → **lost event**
- Message sent, DB rolled back → **ghost event**

### Pattern in this lab

```
BEGIN
  UPDATE business tables
  INSERT INTO outbox (event JSON, routing_key, ...)
COMMIT
-- separate process --
SELECT unpublished FROM outbox → publish → SET published_at
```

Code: `shared/src/outbox.service.ts`, used by order and inventory services.

### What to observe when RabbitMQ is down

1. `POST /orders` still returns 201 — local DB commit succeeds.
2. `outbox` rows stay with `published_at IS NULL`.
3. `GET /metrics` on order-service shows `outbox.unpublished_count > 0`.
4. When RabbitMQ returns, poller drains backlog.

Run: `./scripts/experiments/02-rabbitmq-down.sh`

---

## Idempotency (three layers)

Real systems deliver messages **at least once**. Your handlers must tolerate duplicates.

### Layer 1 — HTTP (`Idempotency-Key`)

Same header → same `orderId`, no duplicate order row.

```bash
# Second call returns idempotentReplay: true
curl -X POST http://localhost:3001/orders \
  -H 'Idempotency-Key: same-key' \
  -H 'Content-Type: application/json' \
  -d '{"productId":1,"quantity":1}'
```

### Layer 2 — Event consumer (`processed_events`)

Before handler runs:

```sql
SELECT 1 FROM processed_events WHERE event_id = $1
```

If present → ACK and skip (`idempotent_skips` in metrics).

Implemented in `shared/src/event-consumer.ts`.

### Layer 3 — Business key (inventory)

`reservations.order_id` is **UNIQUE**. A second `OrderCreated` for the same order (different `eventId`) will not double-decrement stock; service re-emits `InventoryReserved` so the saga can complete.

### Experiment: duplicate same `eventId`

```bash
./scripts/experiments/03-duplicate-events.sh
curl -s http://localhost:3002/metrics | jq '.consumer.idempotent_skips'
```

Expect `idempotent_skips` ≥ 2 after three identical publishes.

---

## Retries and dead-letter queue

### Flow

```
Main queue consumer fails
        │
        ▼
Publish to learning.retry (with x-retry-count, x-original-routing-key)
        │
        ▼
Retry dispatcher sleeps exponential backoff
        │
        ▼
Republish to learning.events (same routing key)
        │
        ├── success → processed_events
        └── fail after max retries → learning.dlx (DLQ)
```

**Backoff:** `RABBITMQ_BACKOFF_BASE_MS * 2^(attempt-1)` (default base 1000ms).

**Max retries:** `RABBITMQ_MAX_RETRIES` (default 3).

### Enable random failures

```bash
./scripts/experiments/05-enable-random-failures.sh

# Watch logs
docker compose -f docker-compose.microservices.yml logs -f inventory-service
```

Look for log statuses: `failed` → `retry_wait` → `processed` or `dlq`.

### Inspect DLQ

RabbitMQ UI → queue `inventory-service.events.dlq` → **Get messages**.

Or metrics: `curl -s http://localhost:3002/metrics | jq '.consumer.dlq_count'`

---

## Eventual consistency

### What the client experiences

| Moment | Order DB status | Inventory stock | Notification |
|--------|-----------------|-----------------|--------------|
| Right after HTTP 201 | `INVENTORY_REQUESTED` | Unchanged | None |
| ~1s later | `CONFIRMED` | Decremented | Email logged |

A UI must **poll** `GET /orders/:id` or use push notifications — not assume 201 means “shipped.”

### Compare to Phase 2

| | Phase 2 monolith | Phase 3 microservices |
|--|------------------|------------------------|
| Pending state | `PENDING` in same DB as stock | `INVENTORY_REQUESTED` — stock elsewhere |
| “Done” for user | Worker sets `COMPLETED` | Order `CONFIRMED` after *two* message hops |
| Failure visibility | `job_logs`, BullMQ | RabbitMQ retry/DLQ + per-service metrics |

### Compare to Phase 1

Phase 1 `POST /orders/sync` returns when stock is already decremented — **immediate consistency**, higher latency under load.

---

## Observability

### Correlation ID

- Incoming: header `x-correlation-id`
- Generated if missing
- Copied into every event and log line

**Trace one order in logs:**

```bash
CID="my-trace-001"
docker compose -f docker-compose.microservices.yml logs 2>&1 | grep "$CID"
```

### Structured logs

Each line is JSON with at least:

- `serviceName`
- `message`
- `status` (`received`, `processed`, `retry`, `dlq`, `published`, …)
- `eventId`, `correlationId` when applicable

### Metrics endpoint

Each service exposes `GET /metrics`:

```bash
curl -s http://localhost:3001/metrics | jq .
curl -s http://localhost:3002/metrics | jq .
curl -s http://localhost:3003/metrics | jq .
```

| Field | Meaning |
|-------|---------|
| `queues.main` | Messages waiting in primary queue |
| `queues.retry` | Backoff retry backlog |
| `queues.dlq` | Poison / exhausted messages |
| `consumer.processed_events` | Successful handler runs |
| `consumer.retries` | Times sent to retry queue |
| `consumer.dlq_count` | Times moved to DLQ |
| `consumer.idempotent_skips` | Duplicate `eventId` ignored |
| `outbox.unpublished_count` | Events not yet on RabbitMQ |

---

## Failure experiments

| # | Script | Stop / break | What you should see |
|---|--------|--------------|---------------------|
| 1 | `01-inventory-down.sh` | inventory container | Orders accepted; outbox publishes; messages pile in `inventory-service.events` |
| 2 | `02-rabbitmq-down.sh` | rabbitmq container | Orders accepted; `outbox.unpublished_count` grows |
| 3 | `03-duplicate-events.sh` | — | `idempotent_skips` increases; stock stable |
| 4 | `04-slow-consumer.sh` | `ARTIFICIAL_CONSUMER_DELAY_MS=10000` | Long gap between `INVENTORY_REQUESTED` and `CONFIRMED` |
| 5 | `05-enable-random-failures.sh` | `SIMULATE_RANDOM_FAILURE=true` | Retries in logs; possible DLQ after max attempts |

**Database failure (manual):** `docker compose -f docker-compose.microservices.yml stop postgres-inventory` — consumers fail, retry, queue grows; restart DB and service to recover.

---

## Code map: where to read what

Recommended reading order:

1. `shared/src/events.ts` — contracts
2. `shared/src/rabbitmq-topology.ts` — wiring
3. `services/order-service/src/orders.service.ts` — saga + outbox writes
4. `services/inventory-service/src/inventory.service.ts` — reservation logic
5. `shared/src/outbox.service.ts` — publisher loop
6. `shared/src/event-consumer.ts` — idempotency + retry + DLQ
7. `services/*/src/rabbit.module.ts` — glue in each service

### Build commands

```bash
npm run build:micro          # all three services
npm run build:all            # monolith + microservices

# Run single service locally (needs infra up)
npm run db:migrate:order
DATABASE_HOST=localhost DATABASE_PORT=5433 DATABASE_NAME=order_db \
  node dist/services/order-service/services/order-service/src/main.js
```

### NestJS project layout

```
shared/src/                    # Cross-service library
services/
  order-service/src/
  inventory-service/src/
  notification-service/src/
```

Each service is a NestJS app with:

`Controller → Service → (Outbox | Consumer via RabbitModule) → raw SQL`

---

## Running locally

### Docker (recommended)

```bash
docker compose -f docker-compose.microservices.yml up --build
./scripts/e2e-microservices.sh
```

### Local processes (advanced)

```bash
docker compose -f docker-compose.microservices.yml up rabbitmq postgres-order postgres-inventory postgres-notification -d

npm install && npm run build:micro

SQL_DIR=services/order-service/sql DATABASE_HOST=localhost DATABASE_PORT=5433 DATABASE_NAME=order_db npm run db:migrate:order
# ... same for inventory :5434, notification :5435

# Three terminals — set RABBITMQ_HOST=localhost and correct DATABASE_* per service
npm run start:order:dev    # if using nest watch on order-service project
```

Environment variables (see `.env.example`):

| Variable | Default | Effect |
|----------|---------|--------|
| `RABBITMQ_MAX_RETRIES` | 3 | Before DLQ |
| `RABBITMQ_BACKOFF_BASE_MS` | 1000 | Retry backoff base |
| `SIMULATE_RANDOM_FAILURE` | false | 30% consumer throws |
| `ARTIFICIAL_CONSUMER_DELAY_MS` | 0 | Slow consumer lab |
| `NOTIFICATION_DELAY_MS` | 500 | Fake email/SMS latency |
| `OUTBOX_POLL_INTERVAL_MS` | 500 | Outbox publisher frequency |

### Load tests

```bash
k6 run load-tests/k6-microservices.js
./load-tests/autocannon-microservices.sh
```

---

## Phase comparison cheat sheet

| Question | Phase 1 | Phase 2 | Phase 3 |
|----------|---------|---------|---------|
| How many databases? | 1 | 1 | 3 |
| Message bus | None | Redis/BullMQ | RabbitMQ |
| Who decrements stock? | API in request | Worker | inventory-service |
| Client “done” means… | Order complete | Order accepted | Order accepted |
| Cross-service transaction? | N/A (monolith) | N/A | **Impossible** |
| Idempotency needed where? | API optional | API + worker | API + every consumer |
| Primary failure backlog | Blocked HTTP | Redis queue | RabbitMQ queues + outbox |

---

## Common misconceptions

**“201 Created means the order is confirmed.”**  
False in Phase 3. It means the order service recorded intent (`INVENTORY_REQUESTED`). Confirmation requires inventory + saga steps.

**“We can fix distributed bugs with a bigger transaction.”**  
There is no distributed `BEGIN` across `order_db` and `inventory_db`. Use saga steps and idempotency instead.

**“RabbitMQ guarantees exactly-once delivery.”**  
It does not. At-least-once is the practical assumption; dedup on `eventId` is mandatory.

**“The outbox is optional sugar.”**  
Without it, DB/broker races create lost or duplicate events under failures — the Phase 2 “orphan PENDING order when Redis is down” lesson, but for AMQP.

**“Microservices are faster.”**  
They trade **request** speed for **operational** complexity. Phase 3 adds network hops; the win is isolation and independent scaling — not magic latency.

**“DLQ means the system is broken.”**  
DLQ means “this message needs human or tooling attention.” It is a safety valve, not an accident.

---

## Related documentation

- [MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md) — condensed architecture reference
- [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md) — Phase 2 BullMQ monolith
- [REQUEST_FLOW.md](./REQUEST_FLOW.md) — Phase 1/2 step-by-step HTTP flows
- [CONCURRENCY.md](./CONCURRENCY.md) — `FOR UPDATE` and race conditions (still applies in inventory-service)

---

## Next steps for your own learning

1. Run the happy path once with `docker compose` logs open in three terminals (one per service).
2. Run experiments 1–5 in order; screenshot RabbitMQ UI queue depths.
3. Read `event-consumer.ts` and trace one message from `received` to `processed` or `dlq`.
4. Add a compensating flow: on `OrderFailed`, publish `ReleaseStock` (design only first).
5. Compare metrics during `k6 run load-tests/k6-microservices.js` — watch outbox and `queues.main`.

This codebase is intentionally small. The goal is to **see** coordination, not to hide it behind frameworks.
