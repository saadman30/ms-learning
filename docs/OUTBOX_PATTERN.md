# Transactional Outbox — Deep Dive

The transactional outbox is one of the strongest patterns in this repo. It sits at the boundary between **local consistency** (PostgreSQL) and **distributed messaging** (RabbitMQ), and it is what makes the order saga reliable without two-phase commit.

This document explains the dual-write problem, how this lab implements the outbox end to end, what the pattern guarantees, what it does **not** guarantee, and why idempotent consumers remain mandatory.

For RabbitMQ topology and consumer mechanics see [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md). For consumer-side dedup see [IDEMPOTENCY.md](./IDEMPOTENCY.md). For saga context see [SAGA_GUIDE.md](./SAGA_GUIDE.md).

---

## Table of contents

1. [The dual-write problem](#the-dual-write-problem)
2. [Why "save DB, then publish" is dangerous](#why-save-db-then-publish-is-dangerous)
3. [The transactional outbox solution](#the-transactional-outbox-solution)
4. [Outbox table schema](#outbox-table-schema)
5. [Writing business data and outbox in one transaction](#writing-business-data-and-outbox-in-one-transaction)
6. [Where the outbox is used in this repo](#where-the-outbox-is-used-in-this-repo)
7. [The background publisher](#the-background-publisher)
8. [What the outbox guarantees](#what-the-outbox-guarantees)
9. [Remaining limitation: publish-then-crash duplicates](#remaining-limitation-publish-then-crash-duplicates)
10. [Why idempotent consumers are still needed](#why-idempotent-consumers-are-still-needed)
11. [Observability and debugging](#observability-and-debugging)
12. [Hands-on experiments](#hands-on-experiments)
13. [Production extensions (not in this lab)](#production-extensions-not-in-this-lab)
14. [What to say in an interview](#what-to-say-in-an-interview)
15. [Code map](#code-map)
16. [Related docs](#related-docs)

---

## The dual-write problem

A microservice that owns data in PostgreSQL and communicates via RabbitMQ must do two writes for many operations:

1. **Persist domain state** — insert or update business tables.
2. **Notify other services** — publish a domain event to the broker.

These are two different systems with **no shared transaction**. You cannot `BEGIN` on Postgres and `COMMIT` on RabbitMQ as one atomic unit. That asymmetry is the **dual-write problem**: any design that treats "write to DB" and "publish to broker" as two independent steps can end up in an inconsistent state.

In this lab, every saga step that emits an event faces this problem:

| Step | Domain write | Event to publish |
|------|--------------|------------------|
| Create order | `orders`, `saga_state` | `OrderCreated` |
| Reserve stock | `inventory`, `reservations` | `InventoryReserved` |
| Reject stock | (no stock change) | `InventoryRejected` |
| Confirm order | `orders` → `CONFIRMED` | `OrderConfirmed` |
| Fail order | `orders` → `FAILED` | `OrderFailed` |

If any of these pairs diverge — DB says one thing, the broker says another — the saga breaks.

---

## Why "save DB, then publish" is dangerous

The most common naive approach is sequential:

```
1. BEGIN … UPDATE/INSERT business tables … COMMIT
2. channel.publish(event)
```

This ordering feels safe ("the data exists before we tell anyone"), but it creates a **lost event** failure mode.

### Failure mode A — DB commits, publish fails

```
COMMIT succeeds          channel.publish() throws or broker is down
     │                              │
     ▼                              ▼
 order exists in DB          no message on RabbitMQ
```

**Symptom:** Order status is `INVENTORY_REQUESTED`, but inventory-service never receives `OrderCreated`. The saga is stuck forever.

**In this lab:** `./scripts/experiments/02-rabbitmq-down.sh` simulates broker unavailability. With a naive publish-after-commit design, you would lose the event entirely. With the outbox, the event survives in Postgres.

### Failure mode B — Publish succeeds, DB rolls back

If you publish **inside** a transaction (before commit) or publish first and then the DB transaction fails:

```
channel.publish() succeeds       ROLLBACK
         │                            │
         ▼                            ▼
 message on RabbitMQ            no order row in DB
```

**Symptom:** Inventory-service reserves stock for an order that does not exist. Downstream services act on a **ghost event**.

### Failure mode C — Process crash between the two steps

Even when both operations succeed individually, a crash between them produces the same classes of inconsistency as A or B depending on which step completed.

### What does not fix it

| Approach | Why it is insufficient |
|----------|------------------------|
| Retry `publish` in a loop | DB may have committed on attempt 1; retries do not help if the process dies after commit |
| "Best effort" logging | Logs are not consumed by other services; the saga still stalls |
| Distributed transactions (2PC/XA) | Heavy, brittle, poor operability; this lab explicitly avoids 2PC |
| Publishing inside the HTTP handler after `COMMIT` | Same lost-event risk whenever RabbitMQ or the network fails |

The outbox does not eliminate dual-write — it **relocates** the second write into the same database transaction as the first, then performs the broker publish asynchronously.

---

## The transactional outbox solution

Instead of publishing to RabbitMQ during business logic, persist an **intent to publish** in an `outbox` table **inside the same DB transaction** as the domain change. A separate **background publisher** reads unpublished rows and sends them to the broker.

```
┌─────────────────────────────────────────────────────────────┐
│  HTTP handler / event consumer (same process)               │
│                                                             │
│  BEGIN                                                      │
│    INSERT/UPDATE business tables                            │
│    INSERT INTO outbox (event payload, routing_key, …)       │
│  COMMIT                         ← atomic: both or neither   │
│                                                             │
│  (RabbitMQ is NOT touched here)                             │
└─────────────────────────────────────────────────────────────┘
                              │
                              │  after commit
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  OutboxService.publishPending() — every 500ms               │
│                                                             │
│  SELECT * FROM outbox WHERE published_at IS NULL            │
│  FOR EACH row:                                              │
│    channel.publish(…)                                       │
│    UPDATE outbox SET published_at = NOW() WHERE id = …      │
└─────────────────────────────────────────────────────────────┘
```

**Core invariant:** If the business row exists, the outbox row exists. If the transaction rolls back, neither exists. The broker is updated **eventually**, not atomically with the commit — but the *intent* is never lost while Postgres is up.

---

## Outbox table schema

Both `order_db` and `inventory_db` define the same outbox shape (`services/order-service/sql/001_schema.sql`, `services/inventory-service/sql/001_schema.sql`):

```sql
CREATE TABLE IF NOT EXISTS outbox (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type VARCHAR(50) NOT NULL,
  routing_key VARCHAR(100) NOT NULL,
  payload JSONB NOT NULL,
  correlation_id UUID NOT NULL,
  published_at TIMESTAMPTZ,          -- NULL = not yet published
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_unpublished ON outbox (created_at)
  WHERE published_at IS NULL;
```

| Column | Role |
|--------|------|
| `payload` | Full `DomainEvent` JSON, including `eventId`, `eventType`, `correlationId`, `payload` |
| `routing_key` | Denormalized for the publisher (`order.created`, `inventory.reserved`, …) |
| `published_at` | `NULL` until the publisher successfully sends to RabbitMQ |
| Partial index | Fast lookup of unpublished rows ordered by `created_at` |

The `eventId` lives inside `payload`, not as a separate column. The publisher deserializes the JSON and uses the stored `eventId` on every republish — important for consumer idempotency (see [Remaining limitation](#remaining-limitation-publish-then-crash-duplicates)).

---

## Writing business data and outbox in one transaction

Business code never calls `channel.publish()` directly. It acquires a `PoolClient`, opens a transaction, performs domain work, calls `outbox.insert(client, event)`, and commits.

### Outbox insert

`shared/src/outbox.service.ts`:

```typescript
async insert(
  client: { query: Pool['query'] },
  event: DomainEvent,
): Promise<void> {
  const routingKey = EVENT_TYPE_TO_ROUTING[event.eventType as EventType];
  await client.query(
    `INSERT INTO outbox (event_type, routing_key, payload, correlation_id)
     VALUES ($1, $2, $3::jsonb, $4)`,
    [
      event.eventType,
      routingKey,
      JSON.stringify(event),
      event.correlationId,
    ],
  );
}
```

The `client` parameter is the **same transaction connection** passed from the caller — not the shared pool. That is what ties the outbox insert to the business write.

### Example: create order

From `services/order-service/src/orders.service.ts`:

```typescript
await client.query('BEGIN');

// 1. Domain writes
const orderResult = await client.query(
  `INSERT INTO orders (product_id, quantity, status, correlation_id)
   VALUES ($1, $2, 'PENDING', $3) RETURNING id`,
  [dto.productId, dto.quantity, correlationId],
);
// … idempotency_keys, saga_state …

// 2. Build event (eventId assigned here, once)
const event = createEvent<OrderCreatedPayload>(
  'OrderCreated',
  correlationId,
  { orderId, productId: dto.productId, quantity: dto.quantity },
);

// 3. Outbox — SAME transaction, SAME client
await this.outbox.insert(client, event);

// 4. More domain updates in same TX
await client.query(
  `UPDATE orders SET status = 'INVENTORY_REQUESTED' WHERE id = $1`,
  [orderId],
);

await client.query('COMMIT');
// RabbitMQ is not touched
```

`createEvent()` in `shared/src/events.ts` assigns `eventId: crypto.randomUUID()` at emission time. That UUID is frozen in the outbox row and republished unchanged on every delivery attempt.

### Example: saga continuation (confirm order)

When order-service handles `InventoryReserved`, it updates order status and outboxes `OrderConfirmed` in one transaction:

```typescript
await client.query('BEGIN');
// … status guard, UPDATE orders, UPDATE saga_state …
const event = createEvent('OrderConfirmed', correlationId, { … });
await this.outbox.insert(client, event);
await client.query('COMMIT');
```

The same pattern applies to `OrderFailed` in `handleInventoryRejected` and to `InventoryReserved` / `InventoryRejected` in inventory-service.

### Anti-pattern this code avoids

```typescript
// ❌ Never do this in saga services
await client.query('COMMIT');
await rabbitChannel.publish(...);  // lost event if broker is down
```

```typescript
// ❌ Also dangerous
await rabbitChannel.publish(...);
await client.query('COMMIT');      // ghost event if TX rolls back
```

---

## Where the outbox is used in this repo

| Service | Publishes via outbox | Consumes events |
|---------|---------------------|-----------------|
| **order-service** | `OrderCreated`, `OrderConfirmed`, `OrderFailed` | `InventoryReserved`, `InventoryRejected` |
| **inventory-service** | `InventoryReserved`, `InventoryRejected` | `OrderCreated` |
| **notification-service** | *(none — read-only consumer)* | `OrderConfirmed`, `OrderFailed` |

Each publishing service has its **own** `outbox` table in its **own** database. There is no central outbox — this matches database-per-service boundaries.

`OutboxService` is instantiated per service (`OrdersService`, `InventoryService`) with that service's Postgres pool.

---

## The background publisher

### Startup

When each publishing service boots, `rabbit.module.ts` starts the poller:

```typescript
onModuleInit() {
  this.orders.getOutbox().startPublisher(async () => this.channel);
  // … event consumers …
}

onModuleDestroy() {
  this.orders.getOutbox().stopPublisher();
}
```

The publisher runs **in-process** alongside HTTP handlers and event consumers — not as a separate worker deployment. That is a simplification for the lab; production often runs relay processes separately.

### Polling loop

`startPublisher()` registers a `setInterval` (default **500ms**, configurable via `OUTBOX_POLL_INTERVAL_MS`):

```typescript
startPublisher(getChannel: () => Promise<Channel>): void {
  this.interval = setInterval(() => {
    void this.publishPending(getChannel);
  }, this.pollIntervalMs);
}
```

Each tick calls `publishPending()`, which:

1. **Obtains a RabbitMQ channel** — if the broker is down, logs `rabbitmq_down` and returns `0` (no crash, no data loss).
2. **Selects up to 50 unpublished rows** — `WHERE published_at IS NULL ORDER BY created_at ASC`.
3. **For each row:**
   - Deserialize `payload` → `DomainEvent`
   - `channel.publish(EXCHANGE_EVENTS, routing_key, body, { persistent: true, headers: { eventId, … } })`
   - If publish returns `false` (channel buffer full / backpressure) → **stop the batch**, leave row unpublished, retry next poll
   - If publish returns `true` → `UPDATE outbox SET published_at = NOW() WHERE id = $1`
4. **Returns** count of rows published this cycle.

### Publisher behaviors worth knowing

| Behavior | Implementation | Effect |
|----------|----------------|--------|
| **Graceful broker outage** | `try/catch` around `getChannel()` | Orders still accepted; backlog grows |
| **Persistent messages** | `persistent: true` | Messages survive broker restart (with durable queues) |
| **FIFO-ish ordering** | `ORDER BY created_at ASC` | Events from one service publish in insertion order (per poller) |
| **Batch limit** | `LIMIT 50` | Prevents one huge backlog from blocking the event loop |
| **Backpressure** | `if (!ok) break` | Does not mark row published when the channel is saturated |

### End-to-end timing

Typical happy path after `POST /orders`:

```
T+0ms     HTTP transaction commits (order + outbox row)
T+0–500ms Outbox poller picks up row (depends on poll phase)
T+~1ms    channel.publish → RabbitMQ
T+~1ms    published_at set
T+…       inventory-service consumer processes OrderCreated
```

Saga latency includes the poll interval. That is an intentional trade-off for simplicity.

---

## What the outbox guarantees

| Guarantee | Meaning |
|-----------|---------|
| **Atomic intent** | Business data and outbox row commit together or roll back together |
| **No lost events (Postgres up)** | If the saga step succeeded locally, an outbox row exists until published |
| **Broker outage tolerance** | Unpublished rows accumulate; they drain when RabbitMQ returns |
| **Same `eventId` on republish** | Payload is immutable; republish sends identical JSON |

| Not guaranteed | Meaning |
|----------------|---------|
| **Exactly-once delivery** | Consumers may see the same event more than once |
| **Immediate publish** | Up to one poll interval delay (default 500ms) |
| **Cross-service atomicity** | Each service has its own local transaction; this is not 2PC |
| **Global ordering** | Only per-service outbox ordering, not across services |

---

## Remaining limitation: publish-then-crash duplicates

The outbox eliminates lost events on the **write** side, but the **publisher** itself is not atomic with RabbitMQ. The critical sequence in `publishPending()` is:

```typescript
const ok = channel.publish(/* … */);   // step 1 — message may already be on the broker

if (!ok) break;

await this.pool.query(                      // step 2 — separate DB round-trip
  `UPDATE outbox SET published_at = NOW() WHERE id = $1`,
  [row.id],
);
```

### The gap

If the process **crashes or is killed after step 1 but before step 2**:

```
channel.publish() → message delivered to RabbitMQ
        │
        │  CRASH (OOM, SIGKILL, deploy, pod eviction)
        ▼
published_at still NULL in outbox
```

On the next poll (possibly after restart), the publisher sees the row as still unpublished and **publishes the same payload again** — including the **same `eventId`**.

```
Timeline:
  Poll 1: publish OrderCreated (eventId=abc) → broker has message
          [crash before UPDATE]
  Poll 2: publish OrderCreated (eventId=abc) → broker has DUPLICATE
```

This is not a bug in the sense of data corruption on the publisher's DB — the outbox row correctly reflects "we are not sure publish completed." It is a fundamental consequence of **at-least-once** relay without a distributed transaction between broker and database.

### Related duplicate paths

The same at-least-once semantics appear elsewhere in the stack:

| Source | Mechanism |
|--------|-----------|
| Outbox publish-then-crash | Described above; same `eventId` |
| Consumer crash after handler, before ACK | RabbitMQ redelivers same message |
| Retry dispatcher | Republishes to main queue after transient failure |
| Network duplicates | Rare but possible at the protocol edge |

The outbox does not remove these — it **moves** the publisher's contribution into the same bucket. End-to-end delivery remains **at-least-once**, not exactly-once.

### What would close the gap (not implemented here)

Production systems sometimes use:

- **Transactional outbox relay with idempotent mark** — e.g. compare broker message ID, or use publisher confirms and only then update `published_at`
- **Change Data Capture (Debezium)** — stream outbox inserts to Kafka/Rabbit with offset tracking
- **`SELECT … FOR UPDATE SKIP LOCKED`** — multiple relay workers without double-publish from the same row (still need confirm-before-ack semantics)
- **Outbox row claim column** — `UPDATE … SET locked_by = $worker WHERE published_at IS NULL RETURNING *` before publish

This lab keeps the simple publish-then-update pattern deliberately, to make the limitation visible and teachable.

---

## Why idempotent consumers are still needed

The outbox solves **producer-side consistency** ("don't lose the intent to emit"). It does **not** solve **consumer-side safety** ("don't apply the same effect twice").

Because delivery is at-least-once, every event handler must be safe to run multiple times. This repo defends consumers at multiple layers (full detail in [IDEMPOTENCY.md](./IDEMPOTENCY.md)):

### Layer 2 — `processed_events` (same `eventId`)

When the outbox republishes after a publish-then-crash, the duplicate carries the **same `eventId`**. `event-consumer.ts` checks before running the handler:

```typescript
const already = await isEventProcessed(options.pool, event.eventId);
if (already) {
  channel.ack(msg);
  return;  // skip handler
}

await handler(event);
await markEventProcessed(options.pool, event);
channel.ack(msg);
```

Experiment: `./scripts/experiments/03-duplicate-events.sh` — publishes identical `OrderCreated` three times; inventory metrics show `idempotent_skips >= 2`.

### Layer 3 — Business-key idempotency (same `orderId`, different `eventId`)

`processed_events` only deduplicates on `eventId`. If a **new** emission occurs for the same business entity (new UUID in `createEvent()`), Layer 2 does not help.

Inventory guards on `reservations.order_id UNIQUE`:

```typescript
const existingReservation = await client.query(
  `SELECT quantity FROM reservations WHERE order_id = $1`,
  [payload.orderId],
);

if (existingReservation.rowCount > 0) {
  // Re-emit InventoryReserved without decrementing stock again
  await this.outbox.insert(client, createEvent('InventoryReserved', …));
  await client.query('COMMIT');
  return;
}
```

Order-service uses **state idempotency** — skip if status is already `CONFIRMED` or `FAILED`.

### How the pieces fit together

```
Outbox pattern          →  producer never loses "I need to send this"
processed_events        →  consumer ignores duplicate same eventId
business-key guards     →  consumer ignores duplicate same orderId
```

Remove any layer and a real failure mode becomes a production incident. The outbox is necessary but not sufficient.

---

## Observability and debugging

### Metrics

Publishing services expose outbox backlog on `GET /metrics`:

```json
{
  "outbox": {
    "unpublished_count": 0,
    "backlog": 0
  }
}
```

`unpublished_count` is rows where `published_at IS NULL`. If this grows while queue depths stay at zero, events have **not left Postgres yet**.

### Structured logs

From `shared/src/outbox.service.ts`:

| `status` | Meaning |
|----------|---------|
| `started` | Poller registered |
| `published` | Row published and `published_at` updated |
| `rabbitmq_down` | Could not connect; rows stay pending |
| `backpressure` | Channel buffer full; batch paused |

Correlate with `correlationId` and `eventId` across services. See [OBSERVABILITY.md](./OBSERVABILITY.md) for the full debugging playbook.

### SQL inspection

```bash
docker compose exec postgres-order psql -U order_user -d order_db -c \
  "SELECT id, event_type, published_at, created_at
   FROM outbox ORDER BY created_at DESC LIMIT 10;"
```

Inventory uses `postgres-inventory` / `inventory_db` on port 5434.

---

## Hands-on experiments

| Script | What it proves |
|--------|----------------|
| [`02-rabbitmq-down.sh`](../scripts/experiments/02-rabbitmq-down.sh) | `POST /orders` succeeds; `outbox.unpublished_count` grows; backlog drains when RabbitMQ restarts |
| [`01-inventory-down.sh`](../scripts/experiments/01-inventory-down.sh) | Outbox publishes; messages wait in queue when consumer is down (downstream of outbox) |
| [`03-duplicate-events.sh`](../scripts/experiments/03-duplicate-events.sh) | Consumer idempotency handles duplicate delivery (complements outbox republish scenario) |

**RabbitMQ down workflow:**

```bash
./scripts/experiments/02-rabbitmq-down.sh
# Observe: order created, outbox.unpublished_count > 0
docker compose start rabbitmq
# Within ~500ms per poll cycle, backlog drains, saga continues
```

---

## Production extensions (not in this lab)

| Gap in lab | Typical production approach |
|------------|---------------------------|
| In-process poller | Dedicated relay worker(s) or CDC (Debezium) |
| 500ms polling | `LISTEN/NOTIFY`, lower interval, or log-based streaming |
| Publish then update `published_at` | Publisher confirms, or claim-and-confirm pattern |
| No outbox retention policy | Archive/delete published rows after N days |
| Single poller per service | `FOR UPDATE SKIP LOCKED` for horizontal relay |
| No cross-row ordering key | Partition by `aggregate_id` if strict per-entity ordering matters |

---

## What to say in an interview

**Problem:** "I need to update my database and notify other services, but I can't atomically commit to both Postgres and RabbitMQ."

**Answer:** "I use the transactional outbox. The business write and an insert into an `outbox` table happen in one local database transaction. A background process publishes unpublished rows to the broker and marks them `published_at`. If RabbitMQ is down, events queue in Postgres — I lose delivery latency, not consistency of intent."

**Follow-up:** "Does that give exactly-once?"

**Answer:** "No. The publisher can crash after a successful publish but before updating `published_at`, which causes a duplicate on the broker. Delivery is at-least-once end to end. Consumers must be idempotent — we dedupe on `eventId` in `processed_events` and on business keys like `order_id` for cases where a new emission UUID might appear."

---

## Code map

| File | Responsibility |
|------|----------------|
| `shared/src/outbox.service.ts` | `insert()`, `startPublisher()`, `publishPending()`, `getBacklogCount()` |
| `shared/src/events.ts` | `createEvent()`, `EVENT_TYPE_TO_ROUTING` |
| `services/order-service/src/orders.service.ts` | Outbox writes on create, confirm, fail |
| `services/inventory-service/src/inventory.service.ts` | Outbox writes on reserve, reject |
| `services/order-service/src/rabbit.module.ts` | Starts/stops publisher on boot/shutdown |
| `services/inventory-service/src/rabbit.module.ts` | Same for inventory-service |
| `services/*/sql/001_schema.sql` | `outbox` table + partial index |
| `shared/src/event-consumer.ts` | Consumer-side `processed_events` dedup |
| `services/*/src/metrics.controller.ts` | `outbox.unpublished_count` |

---

## Related docs

- [RABBITMQ_GUIDE.md](./RABBITMQ_GUIDE.md) — exchanges, queues, consumer retries, DLQ
- [IDEMPOTENCY.md](./IDEMPOTENCY.md) — three-layer consumer dedup (companion to this doc)
- [SAGA_GUIDE.md](./SAGA_GUIDE.md) — how saga steps use the outbox
- [FAILURE_MATRIX.md](./FAILURE_MATRIX.md) — failure scenarios including RabbitMQ down
- [OBSERVABILITY.md](./OBSERVABILITY.md) — tracing events from outbox to DLQ
- [EVENT_CONTRACTS.md](./EVENT_CONTRACTS.md) — event payloads and publish paths
- [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — hands-on Phase 3 walkthrough

**External:** [Transactional Outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) — Chris Richardson
