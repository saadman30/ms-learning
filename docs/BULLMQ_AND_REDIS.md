# Redis and BullMQ — educational guide

This document explains **what Redis does**, **what BullMQ adds on top**, and **how this learning lab wires them together** — with diagrams, mental models, and code taken from the real implementation.

If you already read [REQUEST_FLOW.md](./REQUEST_FLOW.md) (step-by-step curls) or [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md) (experiments), treat this doc as the **conceptual deep dive** behind those walkthroughs.

---

## Table of contents

1. [The problem queues solve](#1-the-problem-queues-solve)
2. [Redis in one minute](#2-redis-in-one-minute)
3. [Why BullMQ instead of raw Redis](#3-why-bullmq-instead-of-raw-redis)
4. [Architecture in this repo](#4-architecture-in-this-repo)
5. [BullMQ vocabulary](#5-bullmq-vocabulary)
6. [What BullMQ stores in Redis](#6-what-bullmq-stores-in-redis)
7. [Redis connection setup](#7-redis-connection-setup)
8. [Producer: enqueue from the API](#8-producer-enqueue-from-the-api)
9. [Consumer: the worker process](#9-consumer-the-worker-process)
10. [Job lifecycle and order statuses](#10-job-lifecycle-and-order-statuses)
11. [Retries, backoff, and idempotency](#11-retries-backoff-and-idempotency)
12. [Concurrency and backpressure](#12-concurrency-and-backpressure)
13. [Observability](#13-observability)
14. [Failure scenarios](#14-failure-scenarios)
15. [Hands-on: inspect Redis and run experiments](#15-hands-on-inspect-redis-and-run-experiments)
16. [Configuration reference](#16-configuration-reference)
17. [Production notes and intentional gaps](#17-production-notes-and-intentional-gaps)
18. [Further reading](#18-further-reading)

---

## 1. The problem queues solve

In the **sync** path, one HTTP request does everything:

```
POST /orders/sync → BEGIN → lock rows → insert order → decrement stock → COMMIT → response
```

The client waits for the full database transaction. Under load, connections and locks pile up; latency grows.

In the **async** path, the API only **accepts** work:

```
POST /orders → INSERT order (PENDING) → enqueue job in Redis → fast HTTP response
                                      ↓
                               worker (later) → transaction → COMPLETED | FAILED
```

| Concern | Sync | Async (queue) |
|--------|------|----------------|
| When does HTTP return? | After all DB work | After insert + enqueue |
| When is stock decremented? | In the request | In the worker |
| Consistency for the client | Immediate | Eventual |
| Where is “work waiting”? | Blocked HTTP threads | Redis queue |

**Redis** holds the **work queue** (durable, shared between processes).  
**PostgreSQL** remains the **source of truth** for orders, inventory, and audit logs.

---

## 2. Redis in one minute

Redis is an **in-memory data store** with optional persistence. You use it for:

- **Caching** — fast reads, TTL expiry
- **Counters** — atomic `INCR`
- **Coordination** — locks, rate limits
- **Messaging** — Pub/Sub, Streams, and (via BullMQ) **job queues**

In Docker Compose this lab runs:

```yaml
redis:
  image: redis:7-alpine
  ports:
    - "6379:6379"
```

Both `api` and `worker` connect with:

- `REDIS_HOST=redis` (in Compose) or `localhost` (local dev)
- `REDIS_PORT=6379`

### Redis is not your order database here

| Store | Role in this project |
|-------|----------------------|
| **PostgreSQL** | Orders, inventory, idempotency keys, `job_logs` |
| **Redis** | BullMQ job metadata, queues, retry scheduling |

If Redis is wiped, you lose **queued jobs**, not committed orders. If Postgres is down, workers cannot finish processing even if Redis still has jobs.

### Pub/Sub vs durable queues (why this lab uses BullMQ)

Redis **Pub/Sub** is fire-and-forget: if no subscriber is connected, the message is gone.

**BullMQ** (built on Redis lists, sorted sets, and Lua scripts) keeps jobs until a worker completes them or they move to a failed set. That matches “process this order later” — not “notify whoever happens to be listening.”

---

## 3. Why BullMQ instead of raw Redis

You *could* implement a queue with Redis Lists (`LPUSH` / `BRPOP`) or [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/) and consumer groups. BullMQ gives you, out of the box:

| Feature | What it means for you |
|---------|------------------------|
| **Named queues** | `orders` queue, `process-order` job type |
| **Job states** | `waiting`, `active`, `completed`, `failed`, `delayed` |
| **Retries + backoff** | Configured once on the `Queue` |
| **Stable `jobId`** | Dedupe enqueue: `order-42` |
| **Workers + concurrency** | N jobs in parallel per process |
| **Stalled job recovery** | Worker crash → job can be picked up again |
| **Metrics helpers** | `queue.getJobCounts()` for `/metrics` |

This repo uses **BullMQ v5** with **ioredis** under the hood (`package.json`: `bullmq`, `ioredis`).

---

## 4. Architecture in this repo

```mermaid
flowchart LR
  Client -->|POST /orders| API
  API -->|INSERT PENDING| PG[(PostgreSQL)]
  API -->|queue.add| Redis[(Redis / BullMQ)]
  Redis -->|Worker polls| Worker
  Worker -->|transaction FOR UPDATE| PG
  API -->|GET /metrics| Redis
```

### Processes and files

| Process | Command | BullMQ role |
|---------|---------|-------------|
| **API** | `node dist/main.js` | **Producer** — `Queue`, enqueue only |
| **Worker** | `node dist/worker/main.js` | **Consumer** — `Worker`, runs `processOrderJob` |

| Path | Responsibility |
|------|----------------|
| `src/queue/redis.connection.ts` | Shared Redis connection options |
| `src/queue/queue.constants.ts` | Queue name `orders`, job name `process-order` |
| `src/queue/order-job.types.ts` | Job payload TypeScript type |
| `src/queue/orders-queue.service.ts` | NestJS service: create `Queue`, `add()` jobs |
| `src/worker/order.processor.ts` | Job handler + `Worker` factory |
| `src/worker/main.ts` | Standalone worker bootstrap (no HTTP) |

The API **never** decrements inventory on the async path. Only the worker does.

---

## 5. BullMQ vocabulary

Think in four layers:

```
Queue (orders)
  └── Job name (process-order)     ← type of work
        └── Job instance (order-42) ← one unit of work + payload
              └── Attempts (1, 2, 3…) ← retries on failure
```

| Term | In this project | Example |
|------|-----------------|---------|
| **Queue** | `ORDERS_QUEUE_NAME` | `'orders'` |
| **Job name** | `ORDER_JOB_NAME` | `'process-order'` |
| **Job data** | `ProcessOrderJobData` | `{ orderId, productId, quantity }` |
| **Job ID** | Stable string | `order-42` (ties to DB order id) |
| **Queue (class)** | `new Queue('orders', …)` | Producer in API |
| **Worker (class)** | `new Worker('orders', handler, …)` | Consumer in worker process |

### Job payload type

```typescript
// src/queue/order-job.types.ts
export interface ProcessOrderJobData {
  orderId: number;
  productId: number;
  quantity: number;
}
```

Constants:

```typescript
// src/queue/queue.constants.ts
export const ORDERS_QUEUE_NAME = 'orders';
export const ORDER_JOB_NAME = 'process-order';
```

---

## 6. What BullMQ stores in Redis

BullMQ namespaces keys under a prefix, typically `bull:<queueName>:…`. For queue `orders` you will see keys like:

| Key pattern (illustrative) | Purpose |
|----------------------------|---------|
| `bull:orders:wait` | Jobs waiting for a worker |
| `bull:orders:active` | Jobs currently being processed |
| `bull:orders:delayed` | Jobs scheduled for retry (sorted set + timestamp) |
| `bull:orders:completed` | Finished jobs (trimmed by `removeOnComplete`) |
| `bull:orders:failed` | Exhausted retries (trimmed by `removeOnFail`) |
| `bull:orders:meta` | Queue metadata |
| `bull:orders:id` | Auto-increment counter (when jobId not fixed) |
| `bull:orders:<jobId>` | Hash with job fields (data, attempts, timestamps) |

You do **not** need to manipulate these keys by hand — BullMQ’s `Queue` and `Worker` classes maintain them. Inspecting them with `redis-cli` is useful when learning (see [§15](#15-hands-on-inspect-redis-and-run-experiments)).

### How a job moves (simplified)

```
add()  →  waiting  →  worker picks up  →  active  →  success  →  completed
                              ↓
                         throw error
                              ↓
                    attempts left?  →  delayed (backoff)  →  waiting  →  active …
                              ↓
                         no attempts  →  failed
```

---

## 7. Redis connection setup

Both `Queue` and `Worker` need a Redis connection. This project centralizes options:

```typescript
// src/queue/redis.connection.ts
import type { ConnectionOptions } from 'bullmq';

export function getRedisConnection(): ConnectionOptions {
  return {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379', 10),
    maxRetriesPerRequest: null,
  };
}
```

### Why `maxRetriesPerRequest: null`?

BullMQ uses **blocking** Redis commands internally (workers wait for new jobs). The ioredis client defaults `maxRetriesPerRequest` to a finite number, which breaks blocking behavior. Setting it to `null` is the [recommended BullMQ + ioredis pairing](https://docs.bullmq.io/guide/connections).

### Connection pooling in practice

- The **API** creates one `Queue` instance in `OrdersQueueService.onModuleInit()` and reuses it.
- The **worker** creates one `Worker` instance at startup.
- ioredis multiplexes commands on connections BullMQ opens — avoid creating a new `Queue` per HTTP request.

For production, you would also set passwords, TLS, timeouts, and separate Redis instances for cache vs queues; this lab keeps a single open Redis on port 6379.

---

## 8. Producer: enqueue from the API

### NestJS module wiring

```typescript
// src/queue/queue.module.ts
@Module({
  providers: [OrdersQueueService],
  exports: [OrdersQueueService],
})
export class QueueModule {}
```

`OrdersService` injects `OrdersQueueService` and calls it **after** the order row is committed as `PENDING`.

### Creating the Queue with default job options

```typescript
// src/queue/orders-queue.service.ts (simplified)
this.queue = new Queue<ProcessOrderJobData>(ORDERS_QUEUE_NAME, {
  connection: getRedisConnection(),
  defaultJobOptions: {
    attempts: 3,                    // from BULLMQ_JOB_ATTEMPTS
    backoff: {
      type: 'exponential',
      delay: 1000,                  // from BULLMQ_BACKOFF_DELAY_MS
    },
    removeOnComplete: { count: 1000 },
    removeOnFail: { count: 500 },
  },
});
```

| Option | Effect |
|--------|--------|
| `attempts` | Max tries before job lands in `failed` |
| `backoff: exponential` | Delay grows: ~1s, ~2s, ~4s (base × 2^n) |
| `removeOnComplete` / `removeOnFail` | Cap Redis memory — old job records trimmed |

### Enqueueing one job per order

```typescript
async enqueueProcessOrder(data: ProcessOrderJobData): Promise<string> {
  const job = await this.queue.add(ORDER_JOB_NAME, data, {
    jobId: `order-${data.orderId}`,
  });
  return String(job.id);
}
```

**Stable `jobId`** is important:

- Retrying the same HTTP request with the same idempotency key must not create two jobs for one order.
- BullMQ rejects duplicate `jobId` if the previous job still exists — here `order-{id}` maps 1:1 to `orders.id`.

### API flow (database first, then Redis)

```typescript
// src/orders/orders.service.ts (conceptual sequence)
await client.query('BEGIN');
// INSERT orders ... status = 'PENDING'
// INSERT idempotency_keys (optional)
await client.query('COMMIT');

await this.ordersQueue.enqueueProcessOrder({
  orderId,
  productId: dto.productId,
  quantity: dto.quantity,
});

return { orderId, status: 'PENDING' };
```

**Teaching moment — no outbox pattern:**  
If Postgres commits but Redis enqueue fails, you get a `PENDING` order with **no job**. The API returns `503`:

```text
Queue unavailable — order saved as PENDING but job was not enqueued
```

Production systems often use a **transactional outbox** table and a relay process; this lab leaves the gap visible on purpose.

### Minimal “hello queue” example (not in repo, for learning)

```typescript
import { Queue } from 'bullmq';

const queue = new Queue('demo', {
  connection: { host: 'localhost', port: 6379, maxRetriesPerRequest: null },
});

await queue.add('say-hello', { message: 'world' }, { jobId: 'hello-1' });
```

---

## 9. Consumer: the worker process

The worker is a **separate Node process** — not inside the Nest HTTP app.

```typescript
// src/worker/main.ts
const pool = new Pool({ /* postgres */ });
const worker = createOrderWorker(pool);
// SIGTERM/SIGINT → worker.close(), pool.end()
```

### Creating the Worker

```typescript
// src/worker/order.processor.ts
export function createOrderWorker(pool: Pool) {
  const concurrency = parseInt(process.env.WORKER_CONCURRENCY || '2', 10);

  const worker = new Worker<ProcessOrderJobData>(
    ORDERS_QUEUE_NAME,
    async (job) => {
      if (job.name !== ORDER_JOB_NAME) {
        throw new Error(`Unknown job name: ${job.name}`);
      }
      await processOrderJob(job, pool);
    },
    {
      connection: getRedisConnection(),
      concurrency,
    },
  );

  worker.on('failed', (job, err) => { /* structured log */ });
  worker.on('completed', (job) => { /* structured log */ });

  return worker;
}
```

| Setting | Meaning |
|---------|---------|
| `ORDERS_QUEUE_NAME` | Must match producer queue name exactly |
| `concurrency` | Up to N jobs run in parallel in **this** process |
| Handler | Receives `Job<ProcessOrderJobData>` with `.data`, `.attemptsMade`, `.id` |

### What `processOrderJob` does (business logic)

High-level steps in `src/worker/order.processor.ts`:

1. Log `job_started` (attempt = `job.attemptsMade + 1`).
2. Optional `ARTIFICIAL_WORKER_DELAY_MS` sleep (backpressure demo).
3. Optional `SIMULATE_RANDOM_FAILURE` (30% throw — retry demo).
4. `BEGIN` transaction.
5. `SELECT status FROM orders WHERE id = $1 FOR UPDATE`.
6. If `COMPLETED` → commit, log `idempotent_skip`, return (no stock change).
7. `UPDATE orders SET status = 'PROCESSING'`.
8. `SELECT stock FROM inventory WHERE id = $1 FOR UPDATE`.
9. If insufficient stock → `FAILED`, commit, return (no throw — job succeeds).
10. Decrement stock, `UPDATE orders SET status = 'COMPLETED'`, `COMMIT`.
11. On unexpected errors → `ROLLBACK`, mark `FAILED`, log `retry_triggered`, **rethrow** so BullMQ retries.

### Minimal Worker example (learning)

```typescript
import { Worker } from 'bullmq';

const worker = new Worker(
  'demo',
  async (job) => {
    console.log(job.name, job.data);
  },
  {
    connection: { host: 'localhost', port: 6379, maxRetriesPerRequest: null },
    concurrency: 1,
  },
);

await worker.close(); // on shutdown
```

---

## 10. Job lifecycle and order statuses

Two parallel state machines exist: **BullMQ job state** (in Redis) and **order status** (in Postgres).

### Order status (Postgres)

| Status | Set by | Meaning |
|--------|--------|---------|
| `PENDING` | API | Order accepted; worker may not have started |
| `PROCESSING` | Worker | Transaction in progress, row locked |
| `COMPLETED` | Worker | Stock decremented successfully |
| `FAILED` | Worker | Out of stock or unrecoverable error path |

Schema constraint from migration:

```sql
-- sql/003_async_schema.sql
CHECK (status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED'))
```

### BullMQ job state (Redis)

Exposed via `GET /metrics`:

```typescript
const counts = await queue.getJobCounts(
  'waiting', 'active', 'completed', 'failed', 'delayed',
);
// depth = waiting + active + delayed
```

| Metric | Interpretation |
|--------|----------------|
| `queue.waiting` | Backlog — workers not keeping up |
| `queue.active` | Currently running jobs |
| `queue.delayed` | Waiting for retry backoff |
| `database.pending_orders` | Orders still `PENDING` in Postgres |

**Request latency ≠ processing latency:** HTTP returns at `PENDING`; use `worker.average_processing_time_ms` from `job_logs` for background duration.

---

## 11. Retries, backoff, and idempotency

### Retries (BullMQ layer)

Configured on the producer `Queue`:

```typescript
defaultJobOptions: {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1000 },
}
```

When the handler **throws**, BullMQ:

1. Marks the attempt failed.
2. If attempts remain, moves the job to **delayed** with increasing wait.
3. Re-delivers to a worker.

Attempt number in logs: `job.attemptsMade + 1` (first run = attempt 1).

### Idempotency layer 1 — API (`Idempotency-Key`)

Same key → same `orderId`, no duplicate row, same stable job id `order-{id}`.

### Idempotency layer 2 — Worker (`COMPLETED` skip)

```typescript
if (status === 'COMPLETED') {
  await client.query('COMMIT');
  // log idempotent_skip — no second inventory decrement
  return;
}
```

Without this, a BullMQ retry after a successful commit would **decrement stock twice**.

### Insufficient stock — succeed the job, fail the order

When `stock < quantity`, the worker sets order `FAILED`, commits, and **returns without throwing**. BullMQ marks the job **completed** (no pointless retries for a business rule failure).

### Random failures — throw to trigger retry

```typescript
if (shouldSimulateRandomFailure() && Math.random() < 0.3) {
  throw new Error('Random failure (experiment: worker retries)');
}
```

Enable with `SIMULATE_RANDOM_FAILURE=true`.

---

## 12. Concurrency and backpressure

```typescript
// WORKER_CONCURRENCY=2 (default in docker-compose.yml)
const worker = new Worker(ORDERS_QUEUE_NAME, handler, { concurrency: 2 });
```

- Two jobs can run **at the same time** in one worker container.
- Postgres `FOR UPDATE` still serializes conflicting rows — two jobs for the **same** order/product contend on locks safely.
- Scale throughput by running **more worker containers**, not only higher concurrency.

**Backpressure demo:** `ARTIFICIAL_WORKER_DELAY_MS=5000` sleeps before DB work. Under load:

- API stays fast.
- `queue.waiting` and `pending_orders` grow.

That is **decoupling**: accept work now, process later.

---

## 13. Observability

### HTTP metrics

```bash
curl -s http://localhost:3000/metrics | jq '{queue:.queue, worker:.worker, database:.database}'
```

Example shape:

```json
{
  "queue": {
    "name": "orders",
    "waiting": 12,
    "active": 2,
    "completed": 400,
    "failed": 1,
    "delayed": 3,
    "depth": 17
  },
  "worker": {
    "retry_events": 5,
    "completed_worker_runs": 380,
    "average_processing_time_ms": 42.5
  },
  "database": {
    "pending_orders": 10,
    "by_status": { "PENDING": 10, "COMPLETED": 390 }
  }
}
```

### Postgres audit trail — `job_logs`

Every significant worker event is persisted:

```sql
-- sql/003_async_schema.sql
CREATE TABLE job_logs (
  id SERIAL PRIMARY KEY,
  order_id INTEGER NOT NULL REFERENCES orders(id),
  bull_job_id VARCHAR(255),
  attempt INTEGER NOT NULL DEFAULT 1,
  event VARCHAR(50) NOT NULL,
  message TEXT,
  duration_ms INTEGER,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Example events: `completed`, `failed`, `idempotent_skip`, `retry_triggered`, `simulated_failure`.

```bash
docker compose exec postgres psql -U postgres -d core_monolith \
  -c "SELECT order_id, event, attempt, message, duration_ms FROM job_logs ORDER BY id DESC LIMIT 10;"
```

### Structured logs

Producer:

```json
{"event":"job_enqueued","orderId":42,"jobId":"order-42","productId":1,"quantity":1}
```

Worker:

```json
{"event":"commit_completed","orderId":42,"durationMs":18,"attempt":1}
```

---

## 14. Failure scenarios

| Failure | What happens | What to learn |
|---------|--------------|--------------|
| **Redis down at enqueue** | Order `PENDING`, HTTP `503`, no job | Queue is a hard dependency for async accept |
| **Worker crash mid-job** | Job may stall; on restart BullMQ reclaims | Redis durability + idempotent worker |
| **Postgres down in worker** | Rollback, throw, retries, backlog grows | Retries ≠ infinite success; need healthy DB |
| **Duplicate HTTP + idempotency key** | Same order, same `jobId` | API-level dedupe |
| **BullMQ retry after COMPLETED** | Worker skips decrement | Worker-level idempotency |
| **Slow worker** | Queue depth rises, API still fast | Measure both latencies |

### Graceful worker shutdown

```typescript
process.on('SIGTERM', () => shutdown('SIGTERM'));
// shutdown → await worker.close()
```

`worker.close()` stops accepting new jobs and waits for in-flight jobs to finish (within BullMQ’s timeout rules), reducing stuck `active` jobs.

---

## 15. Hands-on: inspect Redis and run experiments

### Start the stack

```bash
docker compose up -d --build
```

### Peek at BullMQ keys

```bash
docker compose exec redis redis-cli KEYS 'bull:orders:*'
docker compose exec redis redis-cli LLEN bull:orders:wait
docker compose exec redis redis-cli ZCARD bull:orders:delayed
```

After posting orders:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":1}'
```

Watch counts move:

```bash
watch -n1 'curl -s http://localhost:3000/metrics | jq .queue'
```

### Experiment cheat sheet

| Goal | Command |
|------|---------|
| Retries | `SIMULATE_RANDOM_FAILURE=true docker compose up -d --build worker` |
| Slow backlog | `ARTIFICIAL_WORKER_DELAY_MS=5000 docker compose up -d --build worker` |
| Worker crash | `docker compose kill -s SIGKILL worker` then `docker compose up -d worker` |
| Redis down | `docker compose stop redis` then POST `/orders` |
| Load | `k6 run load-tests/k6-async.js` |

Full narratives: [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md).

### Idempotency curl

```bash
KEY=my-key-1
curl -X POST http://localhost:3000/orders \
  -H "Idempotency-Key: $KEY" \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":1}'
# Repeat → same orderId, "idempotentReplay": true
```

---

## 16. Configuration reference

| Variable | Default | Used by |
|----------|---------|---------|
| `REDIS_HOST` | `localhost` | API + worker |
| `REDIS_PORT` | `6379` | API + worker |
| `WORKER_CONCURRENCY` | `2` | Worker |
| `BULLMQ_JOB_ATTEMPTS` | `3` | Queue defaults |
| `BULLMQ_BACKOFF_DELAY_MS` | `1000` | Exponential backoff base |
| `SIMULATE_RANDOM_FAILURE` | `false` | Worker (~30% throws) |
| `ARTIFICIAL_WORKER_DELAY_MS` | `0` | Worker sleep before DB |

Local dev (two terminals):

```bash
# Terminal 1 — API
npm run start:dev

# Terminal 2 — worker
npm run start:worker:dev
```

---

## 17. Production notes and intentional gaps

This lab **teaches** queue patterns; it is not production-hardened.

| Topic | In this repo | Typical production improvement |
|-------|--------------|--------------------------------|
| Enqueue after commit | Possible orphan `PENDING` | Transactional outbox + relay |
| Redis auth / TLS | Open Redis | ACLs, password, network isolation |
| Dead letter handling | `failed` count in metrics | DLQ queue, alerting, replay tooling |
| Exactly-once | Idempotent worker + stable jobId | Broader saga / event design |
| Multiple job types | Single `process-order` | Separate queues per domain |
| Horizontal scale | One worker service | Multiple worker replicas |

**Redis memory:** `removeOnComplete` / `removeOnFail` cap history; monitor Redis `used_memory` in real deployments.

**Do not use Redis Pub/Sub for order processing** — you need durability and acknowledgements; that is why BullMQ (or Streams + consumer groups) fits better than `PUBLISH`/`SUBSCRIBE`.

---

## 18. Further reading

| Doc | Focus |
|-----|--------|
| [REQUEST_FLOW.md](./REQUEST_FLOW.md) | Curl-by-curl async/sync flows |
| [ASYNC_ARCHITECTURE.md](./ASYNC_ARCHITECTURE.md) | Experiments and sync vs async lessons |
| [CONCURRENCY.md](./CONCURRENCY.md) | `FOR UPDATE`, races, unsafe endpoint |
| [BullMQ docs](https://docs.bullmq.io/) | Official guides (connections, workers, flows) |
| [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/) | Alternative durable messaging primitive |

---

## Quick recap

1. **Redis** stores BullMQ’s queue structures — waiting work, retries, and job metadata.
2. **BullMQ** gives you `Queue` (producer) and `Worker` (consumer) with retries, backoff, and job states.
3. **This API** writes `PENDING` orders to Postgres, then `queue.add('process-order', data, { jobId: 'order-{id}' })`.
4. **This worker** processes jobs in transactions, skips completed orders on retry, and logs to `job_logs`.
5. **Measure both** HTTP latency and `queue.depth` + `worker.average_processing_time_ms` to see the full async story.
