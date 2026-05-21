# Request flow — what happens behind the scenes

This document walks through **one HTTP request** from the moment it hits the API until the system settles. It is written for learning: you should be able to follow along with `curl`, watch logs, and query the database to verify each step.

> **Phase 3 (microservices):** This file covers the **Phase 1/2 monolith** on port 3000. For the RabbitMQ multi-service flow (ports 3001–3003), see **[PHASE3_GUIDE.md](./PHASE3_GUIDE.md)** — end-to-end saga, outbox, and per-service steps.

There are two main paths in the monolith:

| Endpoint | When the client is “done” | When inventory actually changes |
|----------|---------------------------|----------------------------------|
| `POST /orders` (async) | After order is `PENDING` + job is queued | Later, in the **worker** |
| `POST /orders/sync` (sync) | After stock is decremented in the same request | In the **same HTTP request** |

That difference is the core lesson: **request latency** vs **processing latency**.

---

## The cast of characters

Before diving in, know which process touches what:

```
┌─────────┐     HTTP      ┌─────────┐     SQL      ┌────────────┐
│  Client │ ────────────► │   API   │ ───────────► │ PostgreSQL │
└─────────┘               │ (NestJS)│              └────────────┘
                          └────┬────┘
                               │ enqueue job
                               ▼
                          ┌─────────┐
                          │  Redis  │  ← BullMQ stores jobs here
                          └────┬────┘
                               │ pull job
                               ▼
                          ┌─────────┐     SQL      ┌────────────┐
                          │ Worker  │ ───────────► │ PostgreSQL │
                          └─────────┘              └────────────┘
```

- **API** (`docker compose` service `api`): handles HTTP only. For async orders it **never** decrements inventory.
- **Worker** (service `worker`): no HTTP. It reads jobs from Redis and runs the “real” order processing.
- **PostgreSQL**: source of truth for `orders`, `inventory`, `idempotency_keys`, `job_logs`.
- **Redis**: not the database of record — it holds the **queue** (work waiting to be done).

---

## Example setup

Assume the stack is running:

```bash
docker compose up --build
```

Product 1 (Widget A) has stock **100** (from seed data).

---

## Path A — Async order (`POST /orders`)

This is the default learning path (Phase 2).

### What you send

```bash
curl -i -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: learn-demo-001' \
  -d '{"productId": 1, "quantity": 2}'
```

### What you get back (quickly)

```http
HTTP/1.1 201 Created
Content-Type: application/json

{"orderId": 42, "status": "PENDING"}
```

Important: **stock is still 100** at this moment. The client only knows “we accepted the order.” Fulfillment is eventual.

Typical API time: a few milliseconds to tens of ms (insert + Redis enqueue), not the full transaction time.

---

### Step-by-step (behind the scenes)

#### 1. HTTP enters NestJS

```
Client
  → TCP :3000
  → Express (NestJS platform)
  → ValidationPipe on body
```

The body is validated against `CreateOrderDto`:

- `productId` must be an integer ≥ 1
- `quantity` must be a positive integer

Invalid body → `400` before any business logic runs.

#### 2. Controller delegates

`OrdersController.createAsync()` calls `OrdersService.createOrderAsync(dto, idempotencyKey)`.

No inventory logic lives in the controller — only routing.

#### 3. Idempotency check (optional header)

If `Idempotency-Key: learn-demo-001` was sent:

```sql
SELECT order_id FROM idempotency_keys WHERE key = 'learn-demo-001';
```

If a row exists → load order status and **return immediately**:

```json
{"orderId": 42, "status": "PENDING", "idempotentReplay": true}
```

No new order, no new job. Same key always maps to the same order.

#### 4. Light validation (still no stock change)

```sql
SELECT id FROM inventory WHERE id = 1;
```

- Row missing → `404 Product 1 not found`
- Row exists → continue (we do **not** check stock here on purpose — that’s the worker’s job)

#### 5. Database transaction — “reserve intent” only

A connection is taken from the pool. Transaction starts:

```sql
BEGIN;

INSERT INTO orders (product_id, quantity, status)
VALUES (1, 2, 'PENDING')
RETURNING id;
-- → orderId = 42

INSERT INTO idempotency_keys (key, order_id, product_id, quantity)
VALUES ('learn-demo-001', 42, 1, 2);

COMMIT;
```

**State after COMMIT:**

| Table | What changed |
|-------|----------------|
| `orders` | Row `id=42`, `status=PENDING`, quantity=2 |
| `inventory` | **Unchanged** (stock still 100) |
| `idempotency_keys` | Key tied to order 42 |

API logs (structured JSON):

```json
{"event":"request_completed","orderId":42,"status":"PENDING","enqueueMs":2,"durationMs":15}
```

#### 6. Enqueue job in Redis (BullMQ)

After the DB commit, the API talks to Redis:

```typescript
queue.add('process-order', {
  orderId: 42,
  productId: 1,
  quantity: 2
}, { jobId: 'order-42' });
```

- Queue name: `orders`
- Job name: `process-order`
- Stable `jobId`: `order-42` → avoids duplicate jobs for the same order

Redis now holds a job payload. The API’s HTTP handler is almost done.

If Redis is down → `503` with message that order is `PENDING` but not enqueued (a deliberate teaching edge case: DB wrote, queue didn’t).

#### 7. HTTP response returns

Metrics record **request** duration (endpoint `async`), not worker duration.

The TCP connection closes from the client’s perspective. **Phase 2 “feels fast”** because heavy work was deliberately moved out of this path.

---

### What happens next (worker — no HTTP)

The worker process polls Redis. When it picks up `order-42`:

#### W1. Job starts

Logs:

```json
{"event":"job_started","orderId":42,"jobId":"order-42","attempt":1,"productId":1,"quantity":2}
```

Optional experiments:

- `ARTIFICIAL_WORKER_DELAY_MS=5000` → `sleep(5000)` before DB work (queue buildup demo)
- `SIMULATE_RANDOM_FAILURE=true` → 30% chance to throw (retries demo)

#### W2. Transaction + row locks

```sql
BEGIN;

SELECT status FROM orders WHERE id = 42 FOR UPDATE;
-- PENDING → continue (if COMPLETED → skip, see “Idempotent worker” below)

UPDATE orders SET status = 'PROCESSING', updated_at = NOW() WHERE id = 42;

SELECT id, stock FROM inventory WHERE id = 1 FOR UPDATE;
-- stock = 100, quantity needed = 2 → OK

UPDATE inventory SET stock = stock - 2 WHERE id = 1;
-- stock = 98

UPDATE orders SET status = 'COMPLETED', updated_at = NOW() WHERE id = 42;

COMMIT;
```

`FOR UPDATE` locks the order row and the inventory row so two workers cannot oversell the same stock.

#### W3. Audit row

```sql
INSERT INTO job_logs (order_id, bull_job_id, attempt, event, message, duration_ms)
VALUES (42, 'order-42', 1, 'completed', 'Inventory decremented...', 12);
```

Worker logs:

```json
{"event":"commit_completed","orderId":42,"durationMs":12,"attempt":1}
```

#### W4. Final system state

| Where | Value |
|-------|--------|
| `orders.status` | `COMPLETED` |
| `inventory.stock` (product 1) | `98` |
| Redis job | moved to “completed” (kept up to 1000 for metrics) |

The client was told `PENDING` earlier; if they poll `GET /metrics`, they see `pending_orders` go down and inventory reflect the sale **eventually**.

---

### Timeline (async) — one request

```
Client          API                    PostgreSQL           Redis           Worker
  |              |                          |                 |               |
  | POST /orders |                          |                 |               |
  |------------->|                          |                 |               |
  |              | BEGIN, INSERT PENDING    |                 |               |
  |              |------------------------->|                 |               |
  |              | COMMIT                   |                 |               |
  |              |------------------------->|                 |               |
  |              | enqueue job              |                 |               |
  |              |----------------------------------------->|               |
  | 201 PENDING  |                          |                 |               |
  |<-------------|                          |                 |               |
  |              |                          |                 |  pull job     |
  |              |                          |                 |<--------------|
  |              |                          | FOR UPDATE...   |               |
  |              |                          |<----------------|               |
  |              |                          | COMPLETED       |               |
  |              |                          | stock 98        |               |
  |              |                          |                 |               |
  (client may already be gone — work continues)
```

---

## Path B — Sync order (`POST /orders/sync`)

Same business outcome (buy 2 widgets), but **everything happens inside the HTTP request**.

### Example

```bash
curl -i -X POST http://localhost:3000/orders/sync \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: sync-demo-001' \
  -d '{"productId": 1, "quantity": 2}'
```

### Response (when successful)

```json
{
  "order_id": 43,
  "product_id": 1,
  "quantity": 2,
  "remaining_stock": 98,
  "status": "COMPLETED"
}
```

When this returns, **inventory is already 98**. That is **immediate consistency**.

### Behind the scenes (single request, single transaction)

```sql
BEGIN;

SELECT id, stock FROM inventory WHERE id = 1 FOR UPDATE;
-- check stock >= quantity

INSERT INTO orders (product_id, quantity, status)
VALUES (1, 2, 'COMPLETED')
RETURNING id;

UPDATE inventory SET stock = stock - 2 WHERE id = 1;

INSERT INTO idempotency_keys (...);  -- if header present

COMMIT;
```

Optional: `ARTIFICIAL_TX_DELAY=true` runs `SELECT pg_sleep(1)` **inside** the transaction. The client waits the full second — useful to feel **blocking** under load.

No Redis. No worker. Logs prefixed with `[sync]`:

```
[sync] transaction start productId=1
[sync] lock acquired (1ms) productId=1
[sync] commit (1008ms total)
```

### Compare latencies under load

| Observation | Async `POST /orders` | Sync `POST /orders/sync` |
|-------------|----------------------|---------------------------|
| HTTP response time | Low | High (waits for locks + DB) |
| Stock when response arrives | Usually unchanged | Already decremented |
| Work under spike | Queued in Redis | Threads/connections block |
| Consistency model | Eventual | Immediate |

Run both with k6 and watch:

```bash
k6 run load-tests/k6-async.js
k6 run load-tests/k6-sync.js
```

---

## Idempotency — two layers (with examples)

Retries and duplicate clicks are normal in distributed systems. This project handles them in two places.

### Layer 1 — API (`Idempotency-Key`)

**Scenario:** User double-clicks “Place order.”

```bash
# First click
curl -X POST http://localhost:3000/orders \
  -H 'Idempotency-Key: double-click-1' \
  -H 'Content-Type: application/json' \
  -d '{"productId":1,"quantity":1}'
# → {"orderId":50,"status":"PENDING"}

# Second click (same key)
curl -X POST http://localhost:3000/orders \
  -H 'Idempotency-Key: double-click-1' \
  -H 'Content-Type: application/json' \
  -d '{"productId":1,"quantity":1}'
# → {"orderId":50,"status":"PENDING","idempotentReplay":true}
```

Behind the scenes: second request hits `idempotency_keys` **before** inserting a new order. One order row, one BullMQ job id `order-50`.

### Layer 2 — Worker (retry-safe processing)

**Scenario:** Job runs, decrements stock, commits `COMPLETED`, then BullMQ retries anyway (misconfiguration, manual retry, or race).

Worker starts again:

```sql
SELECT status FROM orders WHERE id = 50 FOR UPDATE;
-- status = 'COMPLETED'
```

Worker **skips** inventory update, logs `idempotent_skip`, exits successfully.

Without this check, retries would subtract stock again → **wrong inventory**. Retries and idempotency are coupled concepts.

---

## Retries — what the client does *not* see

With `SIMULATE_RANDOM_FAILURE=true`, roughly 30% of worker runs throw before commit.

**Attempt 1 (fails):**

```
BEGIN → PROCESSING → ... random error ...
ROLLBACK
UPDATE orders SET status = 'FAILED'   -- outside rolled-back tx
throw → BullMQ marks attempt failed
```

`job_logs` gets `retry_triggered`.

**Attempt 2 (BullMQ backoff, exponential):**

Worker runs again. Order may be `FAILED` from attempt 1; worker is not `COMPLETED`, so processing continues, locks inventory, completes.

Client still only saw one `201 PENDING`. Retries are **internal**.

Config (env):

- `BULLMQ_JOB_ATTEMPTS=3`
- `BULLMQ_BACKOFF_DELAY_MS=1000` → delays grow (1s, 2s, 4s, …)

Watch worker logs for `attempt: 2`, `attempt: 3`.

---

## Order status lifecycle

```
                    POST /orders
                         │
                         ▼
                   ┌──────────┐
                   │ PENDING  │  ← API inserted, job may be waiting in Redis
                   └────┬─────┘
                        │ worker picks job
                        ▼
                 ┌─────────────┐
                 │ PROCESSING  │  ← worker holds FOR UPDATE locks
                 └──────┬──────┘
                        │
           ┌────────────┼────────────┐
           ▼                         ▼
    ┌────────────┐            ┌──────────┐
    │ COMPLETED  │            │  FAILED  │
    └────────────┘            └──────────┘
    stock decremented         e.g. out of stock
```

`GET /metrics` exposes counts:

```bash
curl -s http://localhost:3000/metrics | jq '.database.by_status, .queue, .worker'
```

Example shape:

```json
{
  "by_status": {
    "PENDING": 12,
    "PROCESSING": 1,
    "COMPLETED": 400,
    "FAILED": 3
  },
  "queue": {
    "waiting": 10,
    "active": 2,
    "completed": 400,
    "failed": 1,
    "depth": 12
  },
  "worker": {
    "average_processing_time_ms": 8.5,
    "retry_events": 7
  }
}
```

- **`queue.waiting`**: jobs in Redis not yet started
- **`database.PENDING`**: orders accepted by API but not finished (includes jobs waiting + jobs running)
- **`request_latency`**: HTTP only; **`worker.average_processing_time_ms`**: background work

---

## Failure examples from the request’s point of view

### Redis stopped before enqueue

```bash
docker compose stop redis
curl -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -d '{"productId":1,"quantity":1}'
```

Typical outcome:

- Order row may exist as `PENDING` (DB committed)
- Enqueue fails → **503** to client
- Lesson: async systems have **dependencies**; “fast API” still needs Redis to schedule work

### Out of stock (worker decides)

API does not reject for low stock on async path (by design). Worker:

```sql
-- stock = 0, quantity = 2
UPDATE orders SET status = 'FAILED' ...
COMMIT;
-- returns without throwing → job “completes”, no infinite retries
```

Client saw `PENDING` earlier; final state is `FAILED`. They must check metrics or DB — another eventual-consistency lesson.

### Worker killed mid-job

```bash
docker compose kill -s SIGKILL worker
```

Job may stall in `active` until worker restarts. BullMQ returns it to processing. Combined with `FOR UPDATE` and `COMPLETED` skip, recovery stays safe.

---

## Inspecting the truth (learning exercises)

After `POST /orders`, prove each layer:

**1. API did its part (Postgres):**

```bash
docker compose exec postgres psql -U postgres -d core_monolith \
  -c "SELECT id, product_id, quantity, status FROM orders ORDER BY id DESC LIMIT 3;"
```

**2. Queue (metrics):**

```bash
curl -s http://localhost:3000/metrics | jq '.queue'
```

**3. Worker audit trail:**

```bash
docker compose exec postgres psql -U postgres -d core_monolith \
  -c "SELECT order_id, event, attempt, message, duration_ms FROM job_logs ORDER BY id DESC LIMIT 5;"
```

**4. Stock:**

```bash
curl -s http://localhost:3000/metrics | jq '.inventory[] | select(.id==1)'
```

---

## Mental model checklist

After reading this doc, you should be able to answer:

1. **When does the HTTP response return?** — After DB insert (+ enqueue for async), not after stock changes.
2. **Where is stock decremented?** — Only in the worker (async) or in the sync transaction.
3. **What does `PENDING` mean to a user?** — “We took your order,” not “we shipped it.”
4. **Why idempotency twice?** — API stops duplicate orders; worker stops duplicate decrements on retries.
5. **What should I measure?** — Request time on `/metrics` vs `worker.average_processing_time_ms` vs `queue.depth`.

---

## Related docs

- [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md) — experiments (slow worker, Redis/Postgres failure, load tests)
- [CONCURRENCY.md](./CONCURRENCY.md) — `FOR UPDATE`, unsafe endpoint, race conditions
- [README.md](../README.md) — commands and environment variables
