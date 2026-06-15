# Event Contracts

This document is the **API contract between microservices** in the ms-learning lab. Services do not share databases or call each other's HTTP APIs for saga steps. They are coupled only through **published event contracts** — the shape of messages on RabbitMQ.

> **Source of truth in code:** `shared/src/events.ts` (types, routing keys, envelope).  
> **Related docs:** [SAGA_GUIDE.md](./SAGA_GUIDE.md) (orchestration flow), [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) (broker topology).

---

## Table of Contents

1. [Why contracts matter](#1-why-contracts-matter)
2. [Transport and envelope](#2-transport-and-envelope)
3. [Contract overview](#3-contract-overview)
4. [Event specifications](#4-event-specifications)
5. [Saga flow](#5-saga-flow)
6. [Versioning strategy](#6-versioning-strategy)
7. [Backward compatibility rules](#7-backward-compatibility-rules)
8. [Consumer expectations](#8-consumer-expectations)

---

## 1. Why contracts matter

Each service owns a **private PostgreSQL database**. There is no shared schema and no distributed transaction across services.

| Anti-pattern | This project |
|--------------|--------------|
| Service A reads Service B's `orders` table | Each service reads only its own DB |
| Synchronous HTTP chain (`order → inventory → notification`) | Async events via RabbitMQ |
| Implicit "we all know the JSON shape" | Explicit contracts documented here and typed in `shared/src/events.ts` |

When you change a payload field, you are changing a **public API** for every downstream consumer. Treat event contracts like REST API schemas: version them, document them, and evolve them deliberately.

---

## 2. Transport and envelope

| Property | Value |
|----------|-------|
| Exchange | `learning.events` (topic, durable) |
| Message format | JSON UTF-8 |
| Delivery semantics | At-least-once (consumers must be idempotent) |
| Publish path | Transactional outbox → poller → RabbitMQ |

Every domain event uses the same **envelope**. Handlers dispatch on `eventType`; RabbitMQ routes on the **routing key** (mapped 1:1 to `eventType` in this project).

### Envelope fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `eventId` | `string` (UUID) | yes | Unique per emission. Consumer idempotency key (`processed_events.event_id`). |
| `eventType` | `string` | yes | One of the five domain event names below. |
| `correlationId` | `string` (UUID) | yes | End-to-end saga trace ID. Set at HTTP edge (`x-correlation-id` or generated). |
| `timestamp` | `string` (ISO-8601) | yes | UTC time when the event was created. |
| `payload` | `object` | yes | Event-specific body (see per-event specs). |

### Envelope example (structure only)

```json
{
  "eventId": "0e231b3f-9484-44db-baff-17677e6d715b",
  "eventType": "OrderCreated",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:35.762Z",
  "payload": { }
}
```

**Current contract version:** implicit **v1** — there is no `schemaVersion` field yet (see [Versioning strategy](#6-versioning-strategy)).

---

## 3. Contract overview

| Event | Routing key | Producer | Consumer | Queue binding |
|-------|-------------|----------|----------|---------------|
| `OrderCreated` | `order.created` | order-service | inventory-service | `inventory-service.events` |
| `InventoryReserved` | `inventory.reserved` | inventory-service | order-service | `order-service.events` |
| `InventoryRejected` | `inventory.rejected` | inventory-service | order-service | `order-service.events` |
| `OrderConfirmed` | `order.confirmed` | order-service | notification-service | `notification-service.events` |
| `OrderFailed` | `order.failed` | order-service | notification-service | `notification-service.events` |

**Publishers** (events written to outbox):

| Service | Publishes |
|---------|-----------|
| order-service | `OrderCreated`, `OrderConfirmed`, `OrderFailed` |
| inventory-service | `InventoryReserved`, `InventoryRejected` |
| notification-service | — (terminal consumer only) |

**Consumers** (handlers registered in each service's `rabbit.module.ts`):

| Service | Consumes |
|---------|----------|
| order-service | `InventoryReserved`, `InventoryRejected` |
| inventory-service | `OrderCreated` |
| notification-service | `OrderConfirmed`, `OrderFailed` |

---

## 4. Event specifications

### OrderCreated

**Purpose:** Start the inventory reservation step of the order saga.

| Property | Value |
|----------|-------|
| Routing key | `order.created` |
| Producer | order-service |
| Consumer | inventory-service |
| Trigger | `POST /orders` — order row + saga state + outbox row in one DB transaction |
| Saga effect | Order status → `INVENTORY_REQUESTED` |

#### Payload fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `orderId` | `number` | yes | Primary key in `order_db.orders`. Business idempotency key for inventory (`reservations.order_id` UNIQUE). |
| `productId` | `number` | yes | Product to reserve in `inventory_db.inventory`. |
| `quantity` | `number` | yes | Units to reserve. Must be positive (validated at HTTP layer). |

#### Example

```json
{
  "eventId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "eventType": "OrderCreated",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:35.762Z",
  "payload": {
    "orderId": 42,
    "productId": 1,
    "quantity": 2
  }
}
```

#### Consumer behavior (inventory-service)

- Reserve stock and emit `InventoryReserved`, **or**
- Emit `InventoryRejected` if product missing or insufficient stock
- If reservation already exists for `orderId`, re-emit `InventoryReserved` without double-decrementing (business-key idempotency)

---

### InventoryReserved

**Purpose:** Tell the orchestrator that stock was reserved successfully.

| Property | Value |
|----------|-------|
| Routing key | `inventory.reserved` |
| Producer | inventory-service |
| Consumer | order-service |
| Trigger | Successful reservation (or idempotent re-emit on duplicate `OrderCreated`) |
| Saga effect | Order status → `CONFIRMED`; outbox `OrderConfirmed` |

#### Payload fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `orderId` | `number` | yes | Order being confirmed. |
| `productId` | `number` | yes | Product that was reserved. |
| `quantity` | `number` | yes | Reserved quantity. |
| `remainingStock` | `number` | yes | Stock level after reservation (informational; stored in `saga_state`). |

#### Example

```json
{
  "eventId": "b2c3d4e5-f6a7-8901-bcde-f12345678901",
  "eventType": "InventoryReserved",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:36.120Z",
  "payload": {
    "orderId": 42,
    "productId": 1,
    "quantity": 2,
    "remainingStock": 98
  }
}
```

#### Consumer behavior (order-service)

- If order already `CONFIRMED`, no-op (duplicate delivery safe)
- Otherwise update order + saga state, outbox `OrderConfirmed`

---

### InventoryRejected

**Purpose:** Tell the orchestrator that reservation failed (business failure, not infrastructure error).

| Property | Value |
|----------|-------|
| Routing key | `inventory.rejected` |
| Producer | inventory-service |
| Consumer | order-service |
| Trigger | Product not found or `stock < quantity` |
| Saga effect | Order status → `FAILED`; outbox `OrderFailed` |

#### Payload fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `orderId` | `number` | yes | Order that cannot be fulfilled. |
| `productId` | `number` | yes | Product requested. |
| `quantity` | `number` | yes | Quantity requested. |
| `reason` | `string` | yes | Human-readable failure reason (e.g. `Insufficient stock: have 0, need 2`). |

#### Example

```json
{
  "eventId": "c3d4e5f6-a7b8-9012-cdef-123456789012",
  "eventType": "InventoryRejected",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:36.120Z",
  "payload": {
    "orderId": 42,
    "productId": 1,
    "quantity": 2,
    "reason": "Insufficient stock: have 0, need 2"
  }
}
```

#### Consumer behavior (order-service)

- If order already `FAILED`, no-op
- Otherwise update order + saga state, outbox `OrderFailed` with same `reason`

**Note:** This is a **terminal business outcome**. Retrying the message will not create stock.

---

### OrderConfirmed

**Purpose:** Terminal success event — notify the customer (email in this lab).

| Property | Value |
|----------|-------|
| Routing key | `order.confirmed` |
| Producer | order-service |
| Consumer | notification-service |
| Trigger | `handleInventoryReserved` after order → `CONFIRMED` |
| Saga effect | Notification row inserted (email channel) |

#### Payload fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `orderId` | `number` | yes | Confirmed order. |
| `productId` | `number` | yes | Product ordered. |
| `quantity` | `number` | yes | Quantity confirmed. |

#### Example

```json
{
  "eventId": "d4e5f6a7-b8c9-0123-def0-234567890123",
  "eventType": "OrderConfirmed",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:37.450Z",
  "payload": {
    "orderId": 42,
    "productId": 1,
    "quantity": 2
  }
}
```

#### Consumer behavior (notification-service)

- Idempotent on `eventId` via `processed_events`
- Inserts email notification log; does **not** roll back order or inventory on failure (retry/DLQ handles infra errors)

---

### OrderFailed

**Purpose:** Terminal failure event — notify the customer (SMS in this lab).

| Property | Value |
|----------|-------|
| Routing key | `order.failed` |
| Producer | order-service |
| Consumer | notification-service |
| Trigger | `handleInventoryRejected` after order → `FAILED` |
| Saga effect | Notification row inserted (SMS channel) |

#### Payload fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `orderId` | `number` | yes | Failed order. |
| `productId` | `number` | yes | Product requested. |
| `quantity` | `number` | yes | Quantity requested. |
| `reason` | `string` | yes | Failure reason propagated from `InventoryRejected`. |

#### Example

```json
{
  "eventId": "e5f6a7b8-c9d0-1234-ef01-345678901234",
  "eventType": "OrderFailed",
  "correlationId": "20478cb9-e4fc-4222-bb19-4a69f073bce1",
  "timestamp": "2026-05-21T00:06:37.450Z",
  "payload": {
    "orderId": 42,
    "productId": 1,
    "quantity": 2,
    "reason": "Insufficient stock: have 0, need 2"
  }
}
```

#### Consumer behavior (notification-service)

- Idempotent on `eventId`
- Inserts SMS notification log with `reason` in message body

---

## 5. Saga flow

```
POST /orders (order-service)
    │
    ▼
OrderCreated ──────────────────────────► inventory-service
    │                                      │
    │                              InventoryReserved
    │                              InventoryRejected
    ▼                                      │
order-service ◄────────────────────────────┘
    │
    ├── (reserved)  OrderConfirmed ──────► notification-service (email)
    │
    └── (rejected)  OrderFailed ─────────► notification-service (sms)
```

| Step | Event | Order status after step |
|------|-------|-------------------------|
| 1 | `OrderCreated` published | `INVENTORY_REQUESTED` |
| 2a | `InventoryReserved` consumed | `CONFIRMED` |
| 2b | `InventoryRejected` consumed | `FAILED` |
| 3a | `OrderConfirmed` published | (terminal) |
| 3b | `OrderFailed` published | (terminal) |

---

## 6. Versioning strategy

### Current state (v1)

This lab ships **one implicit schema version** per event type. The envelope has no `schemaVersion` field. TypeScript interfaces in `shared/src/events.ts` are the contract.

That is acceptable for a learning project. In production or multi-team environments, you need an explicit versioning story.

### Recommended evolution model

Add a top-level field when you outgrow implicit v1:

```json
{
  "eventId": "...",
  "eventType": "OrderCreated",
  "schemaVersion": 1,
  "correlationId": "...",
  "timestamp": "...",
  "payload": { }
}
```

| Change type | Strategy |
|-------------|----------|
| Add optional payload field | Bump `schemaVersion` **or** keep version, document additive change. Old consumers ignore unknown fields. |
| Add required payload field | **Breaking.** New `schemaVersion` or new event type. Deploy consumers first, then producers. |
| Rename or remove field | **Breaking.** Prefer new event type (e.g. `OrderCreatedV2`) or new routing key (`order.created.v2`) with parallel bindings during migration. |
| Change field type | **Breaking.** New version or new event type. Never silently coerce `string` → `number`. |
| Change semantics (same JSON shape) | **Breaking in practice.** Document clearly; treat as new event or version even if keys are unchanged. |

### Deployment order for breaking changes

1. **Consumers first** — deploy handlers that accept both old and new shapes (or both routing keys).
2. **Dual-write or parallel publish** (optional) — producer emits both versions during transition window.
3. **Producers** — switch to new contract.
4. **Cleanup** — remove old handler paths after traffic drains.

### What this project does *not* have yet

- JSON Schema / Avro / Protobuf definitions
- Schema registry (Confluent, etc.)
- Runtime validation on publish or consume
- `schemaVersion` in the envelope

See [RABBITMQ_GUIDE.md §12](./RABBITMQ_GUIDE.md) for production gaps.

---

## 7. Backward compatibility rules

Follow these rules when changing any event in this codebase:

### Safe (backward compatible)

| Rule | Example |
|------|---------|
| Add **optional** fields to `payload` | Add `customerEmail?: string` to `OrderConfirmed` — old consumers still parse JSON |
| Add envelope metadata that consumers ignore | `schemaVersion`, `source`, `traceparent` |
| Loosen producer validation (wider input) | Accept `quantity` up to 999 if previously capped at 100, as long as consumers already handle the range |
| Document new `reason` string values for `InventoryRejected` | Still a `string`; consumers must not parse `reason` as an enum unless documented |

### Unsafe (breaking — requires coordinated rollout)

| Rule | Example |
|------|---------|
| Remove a payload field | Dropping `remainingStock` from `InventoryReserved` breaks order-service saga state merge |
| Rename a payload field | `orderId` → `order_id` breaks all consumers |
| Change field type | `orderId` from `number` to `string` |
| Add a **required** field without defaults | New consumers expect `warehouseId`; old producers never send it |
| Change `eventType` or routing key without dual binding | `OrderCreated` → `OrderPlaced` leaves inventory queue empty |
| Tighten semantics | `quantity: 0` previously ignored, now rejected — changes observable saga behavior |

### Consumer implementation rules (already applied in this lab)

1. **Ignore unknown JSON keys** — do not fail parse on extra fields.
2. **Idempotency on `eventId`** — at-least-once delivery must not double-apply side effects.
3. **Business-key idempotency where needed** — inventory uses `orderId` on `OrderCreated`, not only `eventId`.
4. **State checks before mutation** — order-service skips if already `CONFIRMED` or `FAILED`.
5. **Do not couple to producer's DB** — only use fields defined in the contract payload.

### Producer implementation rules

1. **Never publish directly to RabbitMQ from business logic** — outbox + same transaction as domain write.
2. **Populate all required payload fields** — partial events break downstream assumptions.
3. **Propagate `correlationId` unchanged** — do not generate a new one mid-saga.
4. **Use stable `reason` strings for machine-adjacent logic** — if consumers ever branch on `reason`, document allowed values; today notification only logs them.

---

## 8. Consumer expectations

### Idempotency

| Layer | Key | Table / mechanism |
|-------|-----|-------------------|
| HTTP | `Idempotency-Key` header | `order_db.idempotency_keys` |
| Event delivery | `eventId` | `processed_events` in each service |
| Business logic | `orderId` (inventory) | `reservations.order_id` UNIQUE |

### Retries and DLQ

Infrastructure failures (DB timeout, transient bug) trigger retry with exponential backoff, then DLQ. **Business rejections** (`InventoryRejected`) are not retried into success — the saga completes with `FAILED`.

### Manual publish (debugging)

```bash
node scripts/publish-event.js order.created '{"eventId":"...","eventType":"OrderCreated","correlationId":"...","timestamp":"2026-01-01T00:00:00.000Z","payload":{"orderId":1,"productId":1,"quantity":1}}'
```

Published messages must match the contract exactly or handlers may nack, retry, or land in DLQ.

---

## Quick reference — TypeScript types

```typescript
// shared/src/events.ts

interface OrderCreatedPayload {
  orderId: number;
  productId: number;
  quantity: number;
}

interface InventoryReservedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  remainingStock: number;
}

interface InventoryRejectedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  reason: string;
}

interface OrderConfirmedPayload {
  orderId: number;
  productId: number;
  quantity: number;
}

interface OrderFailedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  reason: string;
}
```

When you change these interfaces, update this document and coordinate consumer deployments.
