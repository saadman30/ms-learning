# Saga Pattern — Complete Guide

This document explains the **Saga pattern** in depth: what problem it solves, how it differs from distributed transactions, the two main styles (orchestration vs choreography), and exactly how this learning lab implements an **orchestrated saga** across three microservices.

For the full Phase 3 walkthrough (RabbitMQ, outbox, experiments), see [PHASE3_GUIDE.md](./PHASE3_GUIDE.md). For a condensed architecture reference, see [MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md).

---

## Table of contents

1. [The problem: business transactions across services](#the-problem-business-transactions-across-services)
2. [What is a saga?](#what-is-a-saga)
3. [Saga vs distributed transactions (2PC)](#saga-vs-distributed-transactions-2pc)
4. [Orchestration vs choreography](#orchestration-vs-choreography)
5. [Saga in this lab](#saga-in-this-lab)
6. [The order saga: step by step](#the-order-saga-step-by-step)
7. [State machine and `saga_state`](#state-machine-and-saga_state)
8. [Events as saga steps](#events-as-saga-steps)
9. [Failure paths](#failure-paths)
10. [Compensating transactions](#compensating-transactions)
11. [Idempotency: why sagas cannot work without it](#idempotency-why-sagas-cannot-work-without-it)
12. [Outbox pattern and the saga](#outbox-pattern-and-the-saga)
13. [Eventual consistency](#eventual-consistency)
14. [Code map](#code-map)
15. [Observing and debugging a saga](#observing-and-debugging-a-saga)
16. [Failure scenarios and what happens](#failure-scenarios-and-what-happens)
17. [Design trade-offs in this lab](#design-trade-offs-in-this-lab)
18. [Common misconceptions](#common-misconceptions)
19. [Extension exercises](#extension-exercises)
20. [Further reading](#further-reading)

---

## The problem: business transactions across services

In a monolith with one database, placing an order is straightforward:

```
BEGIN
  INSERT INTO orders ...
  UPDATE inventory SET stock = stock - quantity ...
COMMIT
```

Both writes succeed or both roll back. The database guarantees **atomicity**.

In Phase 3 of this lab, the system is split:

| Service | Database | Owns |
|---------|----------|------|
| order-service | `order_db` | Order rows, saga state |
| inventory-service | `inventory_db` | Stock, reservations |
| notification-service | `notification_db` | Sent notifications |

There is **no shared schema** and **no cross-database transaction**. PostgreSQL in `order_db` cannot `BEGIN` a transaction that also locks a row in `inventory_db`.

If order-service wrote to its DB and then called inventory-service over HTTP:

- Inventory could fail after the order was saved → **orphan order**
- Inventory could succeed and then the order write could fail → **reserved stock with no order**
- Network timeouts make it impossible to know which side succeeded → **ambiguous state**

The saga pattern replaces one big atomic transaction with a **sequence of local transactions**, each committed in its own service, coordinated by **messages** and **explicit state**.

---

## What is a saga?

A **saga** is a long-running business process decomposed into **steps**. Each step:

1. Performs a **local transaction** in one service (one database).
2. Publishes an **event** (or sends a command) to trigger the next step.
3. On failure, runs **compensating actions** to undo earlier steps — or marks the process as **failed** when undo is not needed.

Key properties:

| Property | Meaning |
|----------|---------|
| **No global lock** | Each service commits independently |
| **Eventual consistency** | The business outcome becomes true after all steps complete |
| **Explicit state** | Something tracks where the saga is (order status, `saga_state` table, etc.) |
| **Failure is first-class** | Retries, rejections, and compensations are part of the design |

In this lab, the business process is: **create order → reserve inventory → confirm or fail → notify customer**.

That is one saga instance per order.

---

## Saga vs distributed transactions (2PC)

**Two-phase commit (2PC)** and **XA transactions** try to make multiple databases behave like one:

```
Phase 1 — PREPARE:  all participants vote yes/no
Phase 2 — COMMIT:   all commit, or all abort
```

| | 2PC / XA | Saga |
|--|----------|------|
| **Consistency model** | Strong (all-or-nothing at commit time) | Eventual (steps complete over time) |
| **Availability** | Blocks if a participant is slow or down | Each step can proceed or fail independently |
| **Coupling** | Tight — all DBs in one logical transaction | Loose — messages + local commits |
| **Operational complexity** | Coordinators, locks, timeouts | State machines, idempotency, observability |
| **Typical in microservices** | Rare (avoided in cloud-native systems) | Common default |

This lab **explicitly forbids** 2PC. Coordination is via RabbitMQ events, outbox, and saga state in order-service.

---

## Orchestration vs choreography

### Orchestration

One component (the **orchestrator**) knows the full workflow and tells participants what to do — usually by publishing commands/events and reacting to outcomes.

```
                    ┌─────────────────┐
                    │  Order Service  │  ← orchestrator
                    │  (knows steps)  │
                    └────────┬────────┘
                             │
              OrderCreated   │   InventoryReserved / Rejected
                    ─────────► inventory
                    ◄─────────
                             │
              OrderConfirmed │ OrderFailed
                    ─────────► notification
```

**Pros:** Central place for workflow logic, easier to read and change the flow.  
**Cons:** Orchestrator can become a bottleneck; it must stay available for saga progression.

### Choreography

No central brain. Each service listens to events and publishes the next event when its local work is done.

```
OrderCreated → inventory reserves → InventoryReserved → order confirms → OrderConfirmed → notification
```

**Pros:** Decentralized, no single orchestrator service.  
**Cons:** Harder to see the full picture; implicit coupling via event contracts; debugging requires tracing many services.

### What this lab uses

**Orchestration-lite:** order-service is the orchestrator. It:

- Starts the saga on `POST /orders`
- Consumes `InventoryReserved` / `InventoryRejected`
- Emits terminal events `OrderConfirmed` / `OrderFailed`

Inventory and notification are **participants**. They do not know the full saga — they react to one event type each (inventory also publishes outcomes back).

Notification is **outside the core saga loop**: it only reacts to terminal events and does not influence order status.

---

## Saga in this lab

### Participants and roles

| Role | Service | Saga responsibility |
|------|---------|---------------------|
| **Orchestrator** | order-service | Owns order status, `saga_state`, drives confirm/fail |
| **Participant** | inventory-service | Reserve or reject stock; reply with outcome event |
| **Side-effect consumer** | notification-service | Send email/SMS log on terminal events (not a saga step that gates completion) |

### High-level flow

```mermaid
sequenceDiagram
    participant Client
    participant Order as Order Service
    participant Outbox as Outbox (order)
    participant RMQ as RabbitMQ
    participant Inv as Inventory Service
    participant Notif as Notification Service

    Client->>Order: POST /orders
    Order->>Order: Local TX: order + saga_state + outbox(OrderCreated)
    Order-->>Client: 201 INVENTORY_REQUESTED

    Outbox->>RMQ: OrderCreated
    RMQ->>Inv: OrderCreated
    Inv->>Inv: Local TX: reserve stock + outbox(InventoryReserved)
    Outbox->>RMQ: InventoryReserved
    RMQ->>Order: InventoryReserved
    Order->>Order: Local TX: CONFIRMED + outbox(OrderConfirmed)
    Outbox->>RMQ: OrderConfirmed
    RMQ->>Notif: OrderConfirmed
    Notif->>Notif: Insert notification log
```

### Order status = saga progress (user-visible)

The `orders.status` column is the primary **saga progress indicator** exposed to clients:

| Status | Saga meaning |
|--------|----------------|
| `PENDING` | Row inserted; about to request inventory (same HTTP transaction) |
| `INVENTORY_REQUESTED` | Saga started; `OrderCreated` in outbox (published asynchronously) |
| `CONFIRMED` | Inventory reserved; saga succeeded |
| `FAILED` | Inventory rejected (e.g. insufficient stock) |
| `CANCELLED` | Reserved for future compensation / cancel flows (not used yet) |

---

## The order saga: step by step

### Step 1 — Start saga (HTTP, order-service)

**Trigger:** `POST /orders` with optional `Idempotency-Key` and `x-correlation-id`.

**Single local transaction** in `orders.service.ts`:

1. Insert `orders` → `PENDING`
2. Insert `saga_state` → `current_step = 'ORDER_CREATED'`
3. Insert `OrderCreated` into **outbox** (not RabbitMQ yet)
4. Update order → `INVENTORY_REQUESTED`
5. Update `saga_state` → `INVENTORY_REQUESTED`
6. `COMMIT`

**HTTP returns immediately** with `INVENTORY_REQUESTED`. Inventory has not run yet.

This is intentional: the saga is **asynchronous**. The client receives acknowledgment of *intent*, not *completion*.

### Step 2 — Request inventory (outbox → RabbitMQ → inventory)

Background outbox poller publishes `OrderCreated` with routing key `order.created`.

Inventory-service consumes the message and runs **its own local transaction**:

- Lock product row (`SELECT … FOR UPDATE`)
- Decrement stock and insert `reservations`, **or** publish `InventoryRejected`
- Insert outcome event into inventory outbox
- `COMMIT`

Inventory is a **saga participant**, not the orchestrator. It does not update order status directly.

### Step 3 — Orchestrator reacts (order-service consumer)

Order-service consumes `InventoryReserved` or `InventoryRejected`:

**On `InventoryReserved`:**

1. `FOR UPDATE` on order row (concurrency control)
2. If already `CONFIRMED` → no-op (idempotent)
3. Set status `CONFIRMED`, merge `remainingStock` into `saga_state.state`
4. Outbox `OrderConfirmed` in same transaction
5. `COMMIT`

**On `InventoryRejected`:**

1. Same locking and idempotency checks
2. Set status `FAILED`, store `reason` in `saga_state.state`
3. Outbox `OrderFailed`
4. `COMMIT`

### Step 4 — Notify (notification-service, outside core loop)

Notification consumes `OrderConfirmed` or `OrderFailed` and writes to its DB. Failures here do **not** roll back the order or inventory — that is a separate concern (retry/DLQ on the notification consumer).

The **business saga** (order + inventory agreement) is complete at Step 3. Notification is **downstream fan-out**.

---

## State machine and `saga_state`

### Order status state machine

```
                    POST /orders
                         │
                         ▼
                    ┌─────────┐
                    │ PENDING │  (transient, same TX)
                    └────┬────┘
                         │
                         ▼
              ┌──────────────────────┐
              │ INVENTORY_REQUESTED  │◄── saga actively waiting
              └──────────┬───────────┘
                         │
           ┌─────────────┴─────────────┐
           │                           │
           ▼                           ▼
    ┌────────────┐              ┌──────────┐
    │ CONFIRMED  │              │  FAILED  │
    └────────────┘              └──────────┘

    CANCELLED — reserved for compensation extensions
```

Valid transitions in this lab:

- `PENDING` → `INVENTORY_REQUESTED` (always, in create transaction)
- `INVENTORY_REQUESTED` → `CONFIRMED` (on `InventoryReserved`)
- `INVENTORY_REQUESTED` → `FAILED` (on `InventoryRejected`)

There is no transition from `CONFIRMED` back to `INVENTORY_REQUESTED` without a new compensating saga.

### The `saga_state` table

Defined in `services/order-service/sql/001_schema.sql`:

```sql
CREATE TABLE saga_state (
  order_id INTEGER PRIMARY KEY REFERENCES orders(id),
  current_step VARCHAR(50) NOT NULL,
  state JSONB NOT NULL DEFAULT '{}',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

| Column | Purpose |
|--------|---------|
| `order_id` | One saga instance per order |
| `current_step` | Orchestrator step name (`ORDER_CREATED`, `INVENTORY_REQUESTED`, `CONFIRMED`, `FAILED`) |
| `state` | JSON blob accumulating context (`productId`, `quantity`, `remainingStock`, `reason`, …) |

Example after a successful order:

```bash
docker compose exec postgres-order \
  psql -U postgres -d order_db -c \
  "SELECT order_id, current_step, state FROM saga_state WHERE order_id=1;"
```

```text
 order_id |   current_step    |                              state
----------+-------------------+------------------------------------------------------------------
        1 | CONFIRMED         | {"quantity": 2, "productId": 1, "remainingStock": 98}
```

`GET /orders/:id` returns both `status` and `saga` for debugging and UI polling.

---

## Events as saga steps

Each saga step that crosses a service boundary is an **event** with a standard envelope (`shared/src/events.ts`):

```json
{
  "eventId": "uuid",
  "eventType": "OrderCreated",
  "correlationId": "uuid",
  "timestamp": "ISO-8601",
  "payload": { }
}
```

### Saga step ↔ event mapping

| Saga step | Event | Publisher | Consumer | Effect |
|-----------|-------|-----------|----------|--------|
| Request inventory | `OrderCreated` | order-service | inventory-service | Start reservation |
| Inventory OK | `InventoryReserved` | inventory-service | order-service | Confirm order |
| Inventory NOK | `InventoryRejected` | inventory-service | order-service | Fail order |
| Saga success (terminal) | `OrderConfirmed` | order-service | notification-service | Email log |
| Saga failure (terminal) | `OrderFailed` | order-service | notification-service | SMS log |

Routing keys: `order.created`, `inventory.reserved`, `inventory.rejected`, `order.confirmed`, `order.failed`.

`correlationId` ties every event in one saga instance together — use it when grepping logs.

---

## Failure paths

### Insufficient stock (business failure)

Not an infrastructure error. Inventory commits a local transaction that **outboxes `InventoryRejected`**. Order-service moves to `FAILED`. No retry loop fixes this — the saga completed with a **business negative outcome**.

### Consumer crash mid-handler

If inventory crashes **after** DB commit but **before** ACK, RabbitMQ redelivers. Idempotency layers prevent double reservation (see below).

If inventory crashes **before** commit, the message is retried — no partial reservation.

### Broker or publisher down

Order row and outbox row commit together. If RabbitMQ is unavailable, `OrderCreated` stays unpublished until the outbox poller succeeds. Saga is **stuck** at `INVENTORY_REQUESTED` until delivery — not lost.

### Duplicate messages

At-least-once delivery is assumed. Duplicate `InventoryReserved` must not double-confirm. Handlers check current status before updating.

---

## Compensating transactions

A **compensating transaction** undoes a previous saga step when a **later** step fails.

Classic example:

1. Order created ✓
2. Payment charged ✓
3. Shipment fails ✗ → **compensate:** refund payment, cancel order

In this lab:

- **Rejection path** (`InventoryRejected`): inventory never reserved stock, so nothing to undo in inventory. Order moves to `FAILED`. This is a **failure outcome**, not compensation.
- **Success path**: stock is decremented. There is **no** `ReleaseStock` event if something fails after reservation (e.g. notification DLQ). That is an intentional simplification.

A full compensating saga might add:

```
OrderFailed (after reservation) → ReleaseStock command → StockReleased event → ...
```

The `CANCELLED` status and extension exercises below are placeholders for that design.

### Compensation vs rollback

| | DB rollback (monolith) | Saga compensation |
|--|------------------------|-------------------|
| **Scope** | Single transaction | Cross-service, asynchronous |
| **Timing** | Immediate | Eventually |
| **Semantics** | Exact undo | **Semantic** undo (e.g. "refund" ≠ delete payment row) |
| **Failure** | All-or-nothing | Each compensate step can fail → needs idempotency too |

---

## Idempotency: why sagas cannot work without it

Messages can be **delivered more than once**. Saga handlers must be safe to run repeatedly.

This lab uses **three layers**:

### Layer 1 — HTTP idempotency

`Idempotency-Key` on `POST /orders` maps to one `order_id`. Retrying the same HTTP request does not start a second saga.

### Layer 2 — Event idempotency (`processed_events`)

Before running a handler, `event-consumer.ts` checks:

```sql
SELECT 1 FROM processed_events WHERE event_id = $1
```

Duplicate `eventId` → ACK and skip.

### Layer 3 — Business-key idempotency (inventory)

`reservations.order_id` is **UNIQUE**. If `OrderCreated` is processed twice (different `eventId`, same order), inventory sees an existing reservation and **re-emits `InventoryReserved`** without decrementing stock again.

Order-service uses **state idempotency**:

```typescript
if (order.rows[0].status === 'CONFIRMED') {
  await client.query('COMMIT');
  return;
}
```

Without these guards, duplicate events would corrupt saga state.

**Experiment:** `./scripts/experiments/03-duplicate-events.sh`

---

## Outbox pattern and the saga

Saga steps that **publish** the next event must not use "update DB, then publish to RabbitMQ" as two separate operations.

**Anti-pattern:**

```
UPDATE orders SET status = 'CONFIRMED';
await rabbit.publish(...);  // if this fails, DB says confirmed but no OrderConfirmed event
```

**Pattern in this lab:**

```
BEGIN
  UPDATE orders ...
  INSERT INTO outbox (OrderConfirmed, ...)
COMMIT
-- async --
outbox poller → RabbitMQ → SET published_at
```

Every saga transition that emits an event in order-service and inventory-service goes through the outbox in the **same transaction** as the business write.

See [PHASE3_GUIDE.md — Outbox pattern](./PHASE3_GUIDE.md#outbox-pattern) for failure scenarios (e.g. `./scripts/experiments/02-rabbitmq-down.sh`).

---

## Eventual consistency

A saga is **eventually consistent**: there is always a window where state differs across services.

| Moment | order_db.status | inventory_db.stock | notification |
|--------|-----------------|-------------------|--------------|
| Right after HTTP 201 | `INVENTORY_REQUESTED` | Unchanged | None |
| After inventory step | Still `INVENTORY_REQUESTED` or moving | Decremented | None |
| After orchestrator step | `CONFIRMED` | Decremented | None |
| After notification | `CONFIRMED` | Decremented | Email logged |

Typical happy-path latency (no artificial delays): **~200ms–2s** depending on outbox poll interval, consumer load, and `NOTIFICATION_DELAY_MS`.

**UI/API implication:** `POST /orders` returning 201 does **not** mean confirmed. Poll `GET /orders/:id` or subscribe to push notifications.

```bash
watch -n1 'curl -s http://localhost:3001/orders/1 | jq "{id,status,saga}"'
```

---

## Code map

Read in this order to follow one saga through the codebase:

| # | File | What to look for |
|---|------|------------------|
| 1 | `shared/src/events.ts` | Event types, routing keys, envelope |
| 2 | `services/order-service/sql/001_schema.sql` | `orders`, `saga_state`, `outbox` |
| 3 | `services/order-service/src/orders.service.ts` | `createOrder`, `handleInventoryReserved`, `handleInventoryRejected` |
| 4 | `services/order-service/src/rabbit.module.ts` | Wires inventory events to saga handlers |
| 5 | `services/inventory-service/src/inventory.service.ts` | `handleOrderCreated`, reservation idempotency |
| 6 | `shared/src/outbox.service.ts` | Reliable publish after commit |
| 7 | `shared/src/event-consumer.ts` | Idempotency, retry, DLQ |
| 8 | `services/notification-service/src/notification.service.ts` | Terminal event side effects |

### Orchestrator: starting the saga

```typescript
// orders.service.ts — simplified flow
await client.query('BEGIN');
// insert order (PENDING), saga_state, outbox(OrderCreated)
await client.query(`UPDATE orders SET status = 'INVENTORY_REQUESTED' ...`);
await client.query(`UPDATE saga_state SET current_step = 'INVENTORY_REQUESTED' ...`);
await client.query('COMMIT');
```

### Orchestrator: completing the saga

```typescript
// handleInventoryReserved — state check + terminal event
if (order.rows[0].status === 'CONFIRMED') return;
await client.query(`UPDATE orders SET status = 'CONFIRMED' ...`);
await this.outbox.insert(client, createEvent('OrderConfirmed', ...));
await client.query('COMMIT');
```

---

## Observing and debugging a saga

### 1. Correlation ID

Pass a trace id on create:

```bash
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'x-correlation-id: my-saga-trace-001' \
  -d '{"productId":1,"quantity":1}'
```

Grep all services:

```bash
docker compose logs 2>&1 | grep "my-saga-trace-001"
```

### 2. Order + saga snapshot

```bash
curl -s http://localhost:3001/orders/1 | jq .
```

### 3. Metrics

```bash
curl -s http://localhost:3001/metrics | jq '{orders:.database.orders_by_status,outbox:.outbox,consumer:.consumer}'
curl -s http://localhost:3002/metrics | jq '{stock:.database.inventory,consumer:.consumer}'
```

### 4. RabbitMQ UI

http://localhost:15672 — watch queue depth on `inventory-service.events` and `order-service.events` during lag or failures.

### 5. Database inspection

```bash
# Order saga state
docker compose exec postgres-order psql -U postgres -d order_db \
  -c "SELECT id, status FROM orders; SELECT * FROM saga_state;"

# Inventory reservations
docker compose exec postgres-inventory psql -U postgres -d inventory_db \
  -c "SELECT * FROM inventory; SELECT * FROM reservations;"
```

---

## Failure scenarios and what happens

| Scenario | Saga behavior | Status stuck at? |
|----------|---------------|------------------|
| Inventory service down | `OrderCreated` queues; outbox drained | `INVENTORY_REQUESTED` until consumer returns |
| RabbitMQ down | Outbox backlog; no cross-service progress | `INVENTORY_REQUESTED` |
| Duplicate `OrderCreated` | Re-emits `InventoryReserved`; order confirms once | Reaches `CONFIRMED` |
| Insufficient stock | `InventoryRejected` → `FAILED` | Terminal `FAILED` |
| Random consumer failures | Retries with backoff; possible DLQ | Stuck until success or manual DLQ handling |
| Notification fails | Order already `CONFIRMED`; notification retries/DLQ | Saga complete; side effect pending |

Scripts: `scripts/experiments/01-inventory-down.sh` through `05-enable-random-failures.sh`.

---

## Design trade-offs in this lab

| Choice | Rationale |
|--------|-----------|
| Orchestrator in order-service | Clear workflow; matches "order placement" bounded context |
| No HTTP between services | Forces message-based thinking |
| Notification outside saga core | Shows fan-out vs orchestration steps |
| No stock release on late failure | Keeps scope small; left as exercise |
| Outbox + at-least-once | Production-realistic reliability |
| `saga_state` JSON blob | Flexible context without many columns |

---

## Common misconceptions

**"A saga is the same as a workflow engine."**  
A saga is a **pattern** for distributed consistency. You can implement it with code (this lab), Temporal, Camunda, etc.

**"201 Created means the saga finished."**  
It means the orchestrator **accepted** the work and persisted the first step. Completion is `CONFIRMED` or `FAILED`.

**"We should use a distributed transaction instead."**  
Across separate PostgreSQL instances, that usually means 2PC — poor fit for microservices at scale.

**"Choreography is always better because there's no orchestrator."**  
Choreography trades central visibility for decentralization. Both are valid; this lab teaches orchestration first.

**"If notification fails, the order saga should roll back."**  
That would couple core business state to a non-critical side effect. Better: retry notification, DLQ, alert — order stays confirmed.

**"Saga guarantees exactly-once processing."**  
It guarantees ** eventual** business consistency when handlers are **idempotent** under at-least-once delivery.

---

## Extension exercises

1. **Compensating flow:** On payment failure after reservation, publish `ReleaseStock` and transition order to `CANCELLED`.
2. **Timeout step:** If `INVENTORY_REQUESTED` for > N minutes, mark order `FAILED` or retry inventory request.
3. **Choreography variant:** Sketch how notification could listen to `InventoryReserved` directly — list pros/cons vs current design.
4. **Saga audit log:** Append-only `saga_events` table recording every step transition with timestamp.
5. **Human-in-the-loop:** Add `PENDING_APPROVAL` between create and inventory request.

---

## Further reading

- [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — end-to-end lab guide with timelines and experiments
- [MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md) — condensed reference
- [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) — broker topology, retries, DLQ
- Chris Richardson, *Microservices Patterns* — Chapter on sagas (orchestration and choreography)
- Hector Garcia-Molina & Kenneth Salem, *Sagas* (1987 paper) — original long-running transaction idea

---

## Quick reference: one command happy path

```bash
docker compose up --build

curl -X POST http://localhost:3002/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":100}'

curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: saga-doc-demo' \
  -H 'x-correlation-id: saga-doc-demo' \
  -d '{"productId":1,"quantity":2}'

watch -n1 'curl -s http://localhost:3001/orders/1 | jq "{id,status,saga}"'
```

Expected progression: `INVENTORY_REQUESTED` → `CONFIRMED` within a few seconds.
