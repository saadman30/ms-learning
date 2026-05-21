# Architecture evolution: sync monolith → async queue

This document explains how the learning lab evolved from **request–response transactions** to **queue-driven background processing**, and what to observe in each experiment.

## Phase 1 — Synchronous (blocking)

```
Client → POST /orders/sync → BEGIN → FOR UPDATE → INSERT order → UPDATE stock → COMMIT → Response
```

- **Request latency** includes all database work (and optional `pg_sleep(1)` with `ARTIFICIAL_TX_DELAY=true`).
- **Immediate consistency**: when the client gets `201`, inventory is already decremented.
- Under load, connections pile up waiting on locks; the API feels slow.

## Phase 2 — Asynchronous (queue-driven)

```
Client → POST /orders → INSERT order (PENDING) → BullMQ enqueue → Response (fast)
                              ↓
                         Redis queue
                              ↓
                         Worker process
                              ↓
                    PROCESSING → transaction → COMPLETED | FAILED
```

- **Request latency** is only validation + insert + enqueue (milliseconds).
- **Processing latency** happens in the worker; clients see **eventual consistency**.
- `GET /metrics` shows `queue.depth`, `database.pending_orders`, and `worker.average_processing_time_ms`.

## Components

| Service | Role |
|---------|------|
| `api` | HTTP API, enqueues jobs, never decrements inventory |
| `worker` | BullMQ consumer, runs transactions + `FOR UPDATE` |
| `postgres` | Source of truth: orders, inventory, idempotency, job_logs |
| `redis` | BullMQ backing store (durability + retries) |

## Order statuses

| Status | Meaning |
|--------|---------|
| `PENDING` | Created by API; job may not have run yet |
| `PROCESSING` | Worker holds row lock and is in transaction |
| `COMPLETED` | Stock decremented successfully |
| `FAILED` | Insufficient stock or unrecoverable worker error |

## Idempotency (two layers)

### 1. API — `Idempotency-Key` header

Same key → same `orderId` returned; no duplicate rows in `orders` or duplicate jobs (stable BullMQ `jobId: order-{id}`).

### 2. Worker — retry safety

Before decrementing stock, worker checks `status`:

- If already `COMPLETED` → **skip** (no double decrement).
- Retries after random failures or crashes re-enter the transaction safely.

## Learning experiments

### Experiment 1 — Worker retries

```bash
SIMULATE_RANDOM_FAILURE=true docker compose up -d --build worker
```

- ~30% of jobs throw before commit.
- BullMQ retries: 3 attempts, exponential backoff (`BULLMQ_BACKOFF_DELAY_MS`).
- Watch worker logs: `simulated_failure`, `retry_triggered`, `commit_completed`.
- Check `job_logs` table and `metrics.worker.retry_events`.

### Experiment 2 — Idempotency

```bash
KEY=test-key-1
curl -X POST http://localhost:3000/orders \
  -H "Idempotency-Key: $KEY" \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":1}'
# Repeat same request → same orderId, idempotentReplay: true
```

Under `SIMULATE_RANDOM_FAILURE=true`, verify inventory is not over-decremented when jobs retry.

### Experiment 3 — Slow worker (backpressure)

```bash
ARTIFICIAL_WORKER_DELAY_MS=5000 docker compose up -d --build worker
k6 run load-tests/k6-async.js
```

- API stays fast (`http_req_duration` low).
- `metrics.queue.waiting` grows; `pending_orders` increases.
- Demonstrates **decoupling** and graceful degradation (accept work, process later).

### Experiment 4 — Worker crash

```bash
docker compose kill -s SIGKILL worker
# While jobs are PROCESSING
docker compose up -d worker
```

- Stalled jobs become active again after worker restarts (Redis retains jobs).
- Observe retries and `job_logs`.

### Experiment 5 — Redis failure

```bash
docker compose stop redis
curl -X POST http://localhost:3000/orders ...
```

- Enqueue fails → `503` with order left `PENDING` (orphan order lesson).
- API cannot accept async work without the queue.

### Experiment 6 — Database failure

```bash
docker compose stop postgres
# Worker logs: rollback, retries, queue accumulation
```

- Transactions roll back; BullMQ retries create **retry storms** until DB returns.
- Compare with sync: requests would fail immediately instead of backlog building.

## Load testing comparison

Reset between runs:

```bash
curl -X POST http://localhost:3000/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id": 1, "stock": 100}'
curl -X POST http://localhost:3000/metrics/reset
```

| Script | Endpoint | What to compare |
|--------|----------|----------------|
| `k6 run load-tests/k6-sync.js` | `/orders/sync` | High request latency, blocking |
| `k6 run load-tests/k6-async.js` | `/orders` | Low request latency, queue backlog |

Poll metrics while async test runs:

```bash
watch -n1 'curl -s http://localhost:3000/metrics | jq "{queue:.queue, pending:.database.pending_orders, worker:.worker}"'
```

## Key lessons

1. **Immediate vs eventual consistency** — sync response means done; async response means accepted.
2. **Request latency ≠ processing latency** — measure both in `/metrics`.
3. **Retries require idempotency** — without worker skip-on-COMPLETED, inventory would drift.
4. **Queues improve perceived responsiveness** — not always total throughput without enough workers.
5. **Failures propagate differently** — async failures become backlog, retries, and `FAILED` orders.
6. **Dependencies matter** — Redis down blocks enqueue; Postgres down blocks processing but API may still accept PENDING orders.

## Intentional simplifications

- No outbox pattern (enqueue-after-commit orphan risk is a teaching moment).
- No dead-letter UI (inspect BullMQ failed jobs via Redis/metrics).
- Single queue `orders`, one job type `process-order`.
- Raw SQL only; no ORM, Kafka, or microservices.

## Related docs

- [BULLMQ_AND_REDIS.md](./BULLMQ_AND_REDIS.md) — Redis and BullMQ concepts, key layout, producer/consumer code
- [REQUEST_FLOW.md](./REQUEST_FLOW.md) — step-by-step request/worker flow with curl examples
- [CONCURRENCY.md](./CONCURRENCY.md) — `FOR UPDATE`, unsafe endpoint, race conditions
