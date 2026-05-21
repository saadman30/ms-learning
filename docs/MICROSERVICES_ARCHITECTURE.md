# Phase 3 — Event-driven microservices (RabbitMQ)

> **Full documentation:** [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — comprehensive walkthrough with timelines, curl examples, code map, and experiments. This file is a condensed reference.

This phase splits the learning lab into **three independent services** that communicate **only via RabbitMQ**. Each service owns its PostgreSQL database. There is no shared schema and no distributed transaction.

## Evolution

| Phase | Shape | Consistency | Coordination |
|-------|--------|-------------|--------------|
| 1 Sync monolith | One API + one DB | Immediate | Single transaction |
| 2 Async monolith | API + worker + Redis queue | Eventual (queue) | One DB, background jobs |
| 3 Microservices | 3 services + RabbitMQ | Eventual (messages) | Saga + messages |

## Services

```
Client
  │
  ▼
┌─────────────────┐     OrderCreated      ┌──────────────────┐
│  Order Service  │ ────────────────────► │ Inventory Service │
│  (orchestrator) │                         │  (stock/reserve)  │
└────────┬────────┘                         └────────┬─────────┘
         │                                           │
         │◄──── InventoryReserved / Rejected ────────┘
         │
         │ OrderConfirmed / OrderFailed
         ▼
┌─────────────────────┐
│ Notification Service │
│  (email/SMS log)     │
└─────────────────────┘
```

| Service | Port | Database | Consumes | Publishes |
|---------|------|----------|----------|-----------|
| order-service | 3001 | order_db | InventoryReserved, InventoryRejected | OrderCreated, OrderConfirmed, OrderFailed |
| inventory-service | 3002 | inventory_db | OrderCreated | InventoryReserved, InventoryRejected |
| notification-service | 3003 | notification_db | OrderConfirmed, OrderFailed | — |

## Order lifecycle (saga)

| Status | Meaning |
|--------|---------|
| PENDING | Row inserted |
| INVENTORY_REQUESTED | OrderCreated written to outbox |
| CONFIRMED | InventoryReserved processed |
| FAILED | InventoryRejected processed |
| CANCELLED | Reserved for extensions |

The **order service is the saga orchestrator**: it reacts to inventory outcomes and emits terminal events.

## RabbitMQ topology

- **Topic exchange** `learning.events` — all domain events
- **DLX** `learning.dlx` — dead-letter routing
- **Retry exchange** `learning.retry` — failed messages before DLQ

Per service:

- Main queue (bound to relevant routing keys)
- Retry queue + **retry dispatcher** (exponential backoff, preserves routing key)
- DLQ

Routing keys:

- `order.created`
- `inventory.reserved` / `inventory.rejected`
- `order.confirmed` / `order.failed`

## Event envelope

Every message is JSON:

```json
{
  "eventId": "uuid",
  "eventType": "OrderCreated",
  "correlationId": "uuid",
  "timestamp": "ISO-8601",
  "payload": { }
}
```

`correlationId` is set at the HTTP edge (`x-correlation-id` header or generated) and propagated through all events and logs.

## Idempotency

1. **HTTP** — `Idempotency-Key` on `POST /orders` (order DB)
2. **Consumers** — `processed_events` table keyed by `eventId`
3. **Inventory** — `reservations.order_id` UNIQUE prevents double reservation; duplicate `OrderCreated` re-emits `InventoryReserved` safely

## Outbox pattern

Each publishing service:

1. Commits business data + `INSERT INTO outbox` in one transaction
2. Background poller publishes unpublished rows to RabbitMQ
3. Marks `published_at` after successful publish

If RabbitMQ is down, rows stay in outbox — **no lost events** after recovery.

## Retries and DLQ

On handler failure:

1. Increment `x-retry-count` header
2. Publish to retry queue → dispatcher waits `backoff = base * 2^attempt`
3. Republish to `learning.events` with original routing key
4. After `RABBITMQ_MAX_RETRIES` (default 3) → **DLQ** on `learning.dlx`

Enable simulation:

```bash
SIMULATE_RANDOM_FAILURE=true docker compose -f docker-compose.microservices.yml up -d --build inventory-service
```

## Quick start

```bash
docker compose -f docker-compose.microservices.yml up --build
```

| Endpoint | URL |
|----------|-----|
| Create order | http://localhost:3001/orders |
| Order status | http://localhost:3001/orders/:id |
| Metrics | http://localhost:3001/metrics (also :3002, :3003) |
| RabbitMQ UI | http://localhost:15672 (guest/guest) |

### Happy path

```bash
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"productId":1,"quantity":1}'

# Poll eventual consistency
watch -n1 'curl -s http://localhost:3001/orders/1 | jq "{id,status,saga}"'
```

### Reset inventory between runs

```bash
curl -X POST http://localhost:3002/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":100}'
```

## Learning experiments

Scripts in `scripts/experiments/`:

| Script | Lesson |
|--------|--------|
| `01-inventory-down.sh` | Queue buildup, outbox drain when consumer returns |
| `02-rabbitmq-down.sh` | Outbox backlog while broker is offline |
| `03-duplicate-events.sh` | `idempotent_skips` in metrics |
| `04-slow-consumer.sh` | Eventual consistency delay |
| `05-enable-random-failures.sh` | Retries → DLQ |

Manual duplicate publish:

```bash
node scripts/publish-event.js order.created '{"eventId":"...","eventType":"OrderCreated",...}'
```

## Load testing

```bash
k6 run load-tests/k6-microservices.js
chmod +x load-tests/autocannon-microservices.sh && ./load-tests/autocannon-microservices.sh
```

While testing:

```bash
watch -n1 'curl -s http://localhost:3001/metrics | jq "{orders:.database.orders_by_status,outbox:.outbox}"'
```

## Observability

Structured JSON logs include: `serviceName`, `eventId`, `correlationId`, `status`, `timestamp`.

`GET /metrics` per service returns queue depth, consumer stats, outbox backlog, DB state.

## Key lessons

1. **No distributed transactions** — saga + compensating design instead
2. **Messages duplicate** — idempotency is mandatory, not optional
3. **Failure is normal** — retries, DLQ, outbox backlog are expected states
4. **Eventual consistency** — `INVENTORY_REQUESTED` → `CONFIRMED` takes time
5. **Services fail independently** — stop inventory, orders still accepted
6. **Coordination is the hard part** — orchestrator + event contracts + observability
7. **Outbox avoids dual-write** — DB and broker are not atomically coupled

## Project layout

```
shared/src/           # events, RabbitMQ, outbox, consumer framework
services/
  order-service/
  inventory-service/
  notification-service/
docker-compose.microservices.yml
docs/MICROSERVICES_ARCHITECTURE.md
scripts/experiments/
```

## Intentional simplifications

- Choreography-lite saga (orchestrator only in order service)
- No K8s / service mesh / tracing backends
- Retry dispatcher in-process (visible sleeps for learning)
- Single product seed in inventory DB

## Related docs

- [PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — **complete Phase 3 learning guide**
- [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md) — Phase 2 queue monolith
- [REQUEST_FLOW.md](./REQUEST_FLOW.md) — Phase 1/2 request paths
- [CONCURRENCY.md](./CONCURRENCY.md) — locking fundamentals
