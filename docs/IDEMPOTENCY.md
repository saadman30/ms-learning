# Idempotency — Deep Dive

Idempotency is one of the most common interview topics in distributed systems. Interviewers want to hear that you understand **why** duplicates happen, **where** they appear, and **how** you defend each layer without pretending the broker or the network gives you exactly-once delivery.

This lab implements idempotency at **three levels**. Each level guards a different boundary. Together they make the order saga safe under HTTP retries, message redelivery, and outbox republish.

For saga context see [SAGA_GUIDE.md](./SAGA_GUIDE.md). For failure scenarios see [FAILURE_MATRIX.md](./FAILURE_MATRIX.md). For consumer mechanics see [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md).

---

## Table of contents

1. [What idempotency means here](#what-idempotency-means-here)
2. [Why duplicates happen](#why-duplicates-happen)
3. [The three layers (overview)](#the-three-layers-overview)
4. [Layer 1 — HTTP idempotency (`Idempotency-Key`)](#layer-1--http-idempotency-idempotency-key)
5. [Layer 2 — Message idempotency (`processed_events.event_id`)](#layer-2--message-idempotency-processed_eventsevent_id)
6. [Layer 3 — Business idempotency (`reservations.order_id` UNIQUE)](#layer-3--business-idempotency-reservationsorder_id-unique)
7. [Why one layer is not enough](#why-one-layer-is-not-enough)
8. [Bonus: state idempotency in the orchestrator](#bonus-state-idempotency-in-the-orchestrator)
9. [Observing idempotency in action](#observing-idempotency-in-action)
10. [Design trade-offs](#design-trade-offs)
11. [What to say in an interview](#what-to-say-in-an-interview)
12. [Code map](#code-map)
13. [Related docs](#related-docs)

---

## What idempotency means here

An operation is **idempotent** if running it once or many times produces the **same observable outcome**.

In this repo that means:

| Layer | Question it answers |
|-------|---------------------|
| HTTP | "Did this client already place this order?" |
| Message | "Did this consumer already handle this event emission?" |
| Business | "Did we already reserve stock for this order?" |

None of these layers replace the others. They stack because duplicates enter the system at different points with different keys.

---

## Why duplicates happen

### HTTP retries

Clients retry `POST` requests when they see timeouts, connection resets, or `5xx` responses. The server may have **already committed** the order on the first attempt — the client simply never received the response.

Without server-side deduplication, every retry starts a **new saga**: new `order_id`, new `OrderCreated`, new inventory reservation attempt.

### At-least-once message delivery

RabbitMQ in this lab delivers messages **at least once**. A message can be delivered more than once when:

- The consumer crashes **after** processing but **before** ACK
- The broker redelivers an unacknowledged message after a channel closes
- A retry dispatcher republishes the same payload after a transient handler failure
- The outbox poller republishes an event that was already consumed (same `eventId`)

The broker does **not** guarantee exactly-once. Idempotency on the consumer is mandatory, not optional.

### Different keys for the same business action

A single business action can produce **multiple event emissions** with **different `eventId` values**:

- Outbox republish after a broker outage
- Manual replay from a DLQ
- A bug that double-inserts into `outbox` (should not happen, but business-key guards still help)

`eventId` dedup alone cannot protect against "same `orderId`, new `eventId`." That is what business-key idempotency is for.

---

## The three layers (overview)

```
Client                    order-service              inventory-service
  │                            │                            │
  │  POST /orders              │                            │
  │  Idempotency-Key: abc      │                            │
  ├───────────────────────────►│  idempotency_keys.key      │
  │                            │  → one order_id              │
  │                            │                            │
  │                            │  outbox → RabbitMQ         │
  │                            ├───────────────────────────►│
  │                            │                            │  processed_events.event_id
  │                            │                            │  → one handler run per eventId
  │                            │                            │
  │                            │                            │  reservations.order_id UNIQUE
  │                            │                            │  → one reservation per order
```

| Layer | Key | Storage | Service |
|-------|-----|---------|---------|
| 1 — HTTP | `Idempotency-Key` header | `order_db.idempotency_keys` | order-service |
| 2 — Message | `eventId` (UUID per emission) | `processed_events` in each consumer DB | all consumers |
| 3 — Business | `orderId` (domain identifier) | `inventory_db.reservations.order_id UNIQUE` | inventory-service |

---

## Layer 1 — HTTP idempotency (`Idempotency-Key`)

### Problem

`POST /orders` is **not** naturally idempotent. HTTP says `POST` creates a new resource each time. Clients still retry it. The API must make retries safe.

### Mechanism

The client sends an optional `Idempotency-Key` header. The server maps that key to exactly one `order_id`.

**Schema** (`order_db`):

```sql
CREATE TABLE idempotency_keys (
  id SERIAL PRIMARY KEY,
  key VARCHAR(255) NOT NULL UNIQUE,
  order_id INTEGER REFERENCES orders(id),
  product_id INTEGER NOT NULL,
  quantity INTEGER NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

The `UNIQUE` constraint on `key` is the enforcement mechanism. Two concurrent requests with the same key cannot both insert a row.

### Flow

```typescript
// services/order-service/src/orders.controller.ts
@Headers('idempotency-key') idempotencyKey?: string
```

```typescript
// services/order-service/src/orders.service.ts — simplified
if (idempotencyKey) {
  const existing = await findByIdempotencyKey(idempotencyKey);
  if (existing) {
    return { ...existing, idempotentReplay: true };
  }
}

BEGIN;
  INSERT INTO orders ...
  INSERT INTO idempotency_keys (key, order_id, ...)  -- same transaction
  INSERT INTO saga_state ...
  INSERT INTO outbox (OrderCreated, ...)
  UPDATE orders SET status = 'INVENTORY_REQUESTED'
COMMIT;
```

**Race handling:** If two requests arrive simultaneously with the same key, one wins the `INSERT` and the other hits PostgreSQL error `23505` (unique violation). The loser catches that error and replays the lookup:

```typescript
if (err.code === '23505' && idempotencyKey) {
  const replay = await findByIdempotencyKey(idempotencyKey);
  if (replay) return { ...replay, idempotentReplay: true };
}
```

### Try it

```bash
# First call — creates order
curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-same-order' \
  -d '{"productId":1,"quantity":1}' | jq

# Second call — same key, same orderId, idempotentReplay: true
curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-same-order' \
  -d '{"productId":1,"quantity":1}' | jq
```

**Expected:** Same `orderId` on both responses. Second response includes `"idempotentReplay": true`. Only one row in `orders`, one `OrderCreated` in outbox.

### What this layer does *not* cover

- Duplicate RabbitMQ deliveries (no HTTP involved)
- A client that sends **different** keys for the same intent (client bug — needs idempotency key generation discipline)
- Requests without an `Idempotency-Key` header (each `POST` creates a new order)

---

## Layer 2 — Message idempotency (`processed_events.event_id`)

### Problem

Even with perfect HTTP idempotency, the same event can reach a consumer **more than once**. The handler must not run its side effects twice for the same `eventId`.

### Mechanism

Every event carries a unique `eventId` (UUID), assigned at emission time in `createEvent()`:

```typescript
// shared/src/events.ts
eventId: eventId ?? crypto.randomUUID(),
```

Each consuming service has its own `processed_events` table:

```sql
CREATE TABLE processed_events (
  event_id UUID PRIMARY KEY,
  event_type VARCHAR(50) NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

`event_id` is the primary key — one row per processed event, per service.

### Flow

Implemented in `shared/src/event-consumer.ts`:

```
receive message
    │
    ▼
parse eventId
    │
    ▼
SELECT 1 FROM processed_events WHERE event_id = $1
    │
    ├── row exists → ACK, increment idempotent_skips, skip handler
    │
    └── not found → run handler
                        │
                        ▼
                  INSERT INTO processed_events (event_id, event_type)
                        │
                        ▼
                      ACK
```

```typescript
const already = await isEventProcessed(options.pool, event.eventId);
if (already) {
  options.metrics.recordIdempotentSkip();
  channel.ack(msg);
  return;
}

await handler(event);
await markEventProcessed(options.pool, event);
channel.ack(msg);
```

**Order matters:** Check **before** side effects. Record **after** successful handler completion. If the handler throws, no row is inserted — the message goes to retry/DLQ and may be redelivered legitimately.

`markEventProcessed` uses `ON CONFLICT (event_id) DO NOTHING` as a safety net for races.

### Which services have `processed_events`

| Service | Database | Events consumed |
|---------|----------|-----------------|
| order-service | `order_db` | `InventoryReserved`, `InventoryRejected` |
| inventory-service | `inventory_db` | `OrderCreated` |
| notification-service | `notification_db` | `OrderConfirmed`, `OrderFailed` |

Each service tracks its **own** processed events. There is no shared dedup table across services — and there does not need to be, because each handler runs in its own database boundary.

### Try it

```bash
./scripts/experiments/03-duplicate-events.sh

curl -s http://localhost:3002/metrics | jq '.consumer.idempotent_skips'
```

Experiment 3 publishes the **same** `OrderCreated` JSON three times (identical `eventId`). Expect `idempotent_skips >= 2` on inventory-service metrics.

### What this layer does *not* cover

- Two different `eventId` values for the same `orderId` (outbox republish with new UUID, manual replay, etc.)
- Cross-service dedup (each service has its own table by design)

---

## Layer 3 — Business idempotency (`reservations.order_id` UNIQUE)

### Problem

`eventId` identifies a **message emission**. `orderId` identifies a **business entity**. They are not the same thing.

Consider: outbox republish after RabbitMQ was down, or a second `OrderCreated` somehow emitted for an order that already exists. Each emission gets a **new** `eventId`. Layer 2 will happily run the handler again.

For inventory, running `handleOrderCreated` twice would **decrement stock twice** for one order — unless the handler is idempotent on the business key.

### Mechanism

```sql
CREATE TABLE reservations (
  id SERIAL PRIMARY KEY,
  order_id INTEGER NOT NULL UNIQUE,  -- one reservation per order
  product_id INTEGER NOT NULL,
  quantity INTEGER NOT NULL CHECK (quantity > 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

The handler checks for an existing reservation **before** decrementing stock:

```typescript
// services/inventory-service/src/inventory.service.ts — simplified
const existingReservation = await client.query(
  `SELECT quantity FROM reservations WHERE order_id = $1`,
  [payload.orderId],
);

if (existingReservation.rowCount > 0) {
  // Reservation already exists — do NOT decrement stock again
  // Re-emit InventoryReserved so the saga can complete
  await outbox.insert(client, createEvent('InventoryReserved', ...));
  COMMIT;
  return;
}

// First time — lock row, decrement stock, insert reservation
UPDATE inventory SET stock = stock - $1 WHERE id = $2;
INSERT INTO reservations (order_id, product_id, quantity)
  VALUES ($1, $2, $3)
  ON CONFLICT (order_id) DO NOTHING;
```

**Why re-emit `InventoryReserved`?** The saga orchestrator may still be waiting. A duplicate `OrderCreated` might arrive because the first `InventoryReserved` was lost or the orchestrator never saw it. Re-emitting is safe: order-service guards on status (see below).

### The `eventId` vs `orderId` distinction

| Key | Scope | Example duplicate scenario |
|-----|-------|---------------------------|
| `eventId` | One broker message emission | Consumer crash before ACK → same message redelivered |
| `orderId` | One business order | Outbox republish, replay, or second emission for same order |

Layer 2 stops the first case. Layer 3 stops the second.

### Try it

There is no dedicated script for "same `orderId`, different `eventId`" — it is covered implicitly when you understand experiment 3 plus saga replay. To reason through it manually:

1. Place an order and wait for `CONFIRMED`.
2. Publish a **new** `OrderCreated` with a **new** `eventId` but the **same** `orderId` (edit `scripts/publish-event.js` payload).
3. Observe: stock unchanged, `InventoryReserved` re-emitted, order stays `CONFIRMED`.

---

## Why one layer is not enough

| Scenario | Layer 1 | Layer 2 | Layer 3 |
|----------|---------|---------|---------|
| Client retries `POST /orders` (same key) | ✅ | — | — |
| Same `eventId` redelivered to consumer | — | ✅ | — |
| Same `orderId`, new `eventId` (`OrderCreated` again) | — | ❌ (new eventId) | ✅ |
| Two different clients, no idempotency key | ❌ | — | — |

**Interview sound bite:** "We assume at-least-once delivery, so consumer idempotency on `eventId` is table stakes. But `eventId` dedup is not sufficient for domain side effects — you also need business-key guards where the natural key is `orderId`, not the message UUID."

---

## Bonus: state idempotency in the orchestrator

Order-service uses a fourth pattern worth mentioning: **state idempotency** (guard on current status before transitioning).

```typescript
// services/order-service/src/orders.service.ts
if (order.rows[0].status === 'CONFIRMED') {
  await client.query('COMMIT');
  return;  // duplicate InventoryReserved — no-op
}

if (order.rows[0].status === 'FAILED') {
  await client.query('COMMIT');
  return;  // duplicate InventoryRejected — no-op
}
```

This protects the orchestrator when terminal events are redelivered or when inventory re-emits `InventoryReserved` on a duplicate `OrderCreated`. It is not a separate storage table — it is a **read-your-state** guard inside the handler.

| Pattern | Key | Where |
|---------|-----|-------|
| State idempotency | Current `orders.status` | `orders.service.ts` handlers |

---

## Observing idempotency in action

### Metrics

```bash
# Consumer dedup skips (Layer 2)
curl -s http://localhost:3002/metrics | jq '.consumer.idempotent_skips'

# Full consumer snapshot
curl -s http://localhost:3002/metrics | jq '.consumer'
```

| Metric | Meaning |
|--------|---------|
| `idempotent_skips` | Messages ACKed without running handler (duplicate `eventId`) |
| `processed_events` | Successful handler completions |
| `failed_events` | Handler threw (may retry → more delivery attempts) |

### Logs

Look for these `status` values in structured logs:

| status | Layer |
|--------|-------|
| `idempotent_skip` | Layer 2 — `event-consumer.ts` |
| `idempotent_order` | Layer 3 — duplicate `OrderCreated`, reservation exists |
| HTTP response `idempotentReplay: true` | Layer 1 — `orders.service.ts` |

### Database checks

```bash
# Layer 1 — one row per client key
docker compose exec postgres-order psql -U order -d order_db \
  -c "SELECT key, order_id FROM idempotency_keys ORDER BY created_at DESC LIMIT 5;"

# Layer 2 — events this service has handled
docker compose exec postgres-inventory psql -U inventory -d inventory_db \
  -c "SELECT event_id, event_type, processed_at FROM processed_events ORDER BY processed_at DESC LIMIT 5;"

# Layer 3 — one reservation per order
docker compose exec postgres-inventory psql -U inventory -d inventory_db \
  -c "SELECT order_id, product_id, quantity FROM reservations ORDER BY created_at DESC LIMIT 5;"
```

---

## Design trade-offs

| Choice | Benefit | Cost |
|--------|---------|------|
| Optional `Idempotency-Key` | Simple demos without header | Clients that omit it get no HTTP dedup |
| `processed_events` per service | Clean service boundaries | No central dedup view |
| Record after handler success | Retries work on real failures | Crash between handler and insert → duplicate handler run (Layer 3 catches inventory) |
| Re-emit on duplicate `orderId` | Saga can complete after message loss | Extra `InventoryReserved` event (orchestrator no-ops if already `CONFIRMED`) |
| No TTL on `idempotency_keys` | Keys work forever | Table grows; production systems often expire keys after 24–72h |

**Production extensions** (not implemented in this lab): store idempotency key + **request hash** to reject same key with different body; transactional outbox + `processed_events` insert in one DB transaction; distributed idempotency store for very high volume.

---

## What to say in an interview

1. **"We assume at-least-once delivery."** — RabbitMQ redelivers. Retries republish. Idempotency is not optional.

2. **"We use three layers because duplicates have different keys."**
   - HTTP: client intent (`Idempotency-Key`)
   - Message: emission (`eventId`)
   - Business: domain entity (`orderId`)

3. **`eventId` dedup is necessary but not sufficient.** — Two emissions for the same order have different UUIDs. Stock reservation must be keyed on `orderId`.

4. **"Check before side effects, record after success."** — The consumer pattern in `event-consumer.ts`. Wrong order causes double-charge or double-reserve.

5. **"Idempotency keys need a unique constraint and race handling."** — `23505` catch in `createOrder` shows you have thought about concurrent retries.

6. **"Terminal state guards complete the picture."** — Orchestrator skips `CONFIRMED` → `CONFIRMED` transitions when inventory re-emits.

---

## Code map

| File | Responsibility |
|------|----------------|
| `services/order-service/src/orders.controller.ts` | Reads `Idempotency-Key` header |
| `services/order-service/src/orders.service.ts` | HTTP idempotency + state guards |
| `services/order-service/sql/001_schema.sql` | `idempotency_keys`, `processed_events` |
| `shared/src/event-consumer.ts` | Message idempotency check + record |
| `shared/src/events.ts` | `eventId` generation (`createEvent`) |
| `services/inventory-service/src/inventory.service.ts` | Business-key reservation idempotency |
| `services/inventory-service/sql/001_schema.sql` | `reservations.order_id UNIQUE` |
| `shared/src/consumer-metrics.ts` | `idempotent_skips` counter |
| `scripts/experiments/03-duplicate-events.sh` | Layer 2 experiment |

---

## Related docs

- [FAILURE_MATRIX.md](./FAILURE_MATRIX.md) — Failure modes mapped to each idempotency layer
- [SAGA_GUIDE.md](./SAGA_GUIDE.md) — Why sagas require idempotency
- [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) — At-least-once delivery and consumer flow
- [EVENT_CONTRACTS.md](./EVENT_CONTRACTS.md) — `eventId` and `orderId` field definitions
- [OBSERVABILITY.md](./OBSERVABILITY.md) — Tracing and filtering by `eventId`
- [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — Full Phase 3 walkthrough
