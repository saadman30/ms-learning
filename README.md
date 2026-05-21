# Distributed Systems Learning Lab — Inventory & Orders

A deliberately small NestJS service to learn **async workflows**, **queue-based processing**, **retries**, **eventual consistency**, and **idempotency**—before microservices.

Evolution path:

1. **Phase 1 (sync):** `POST /orders/sync` — transaction + `SELECT ... FOR UPDATE` in the request.
2. **Phase 2 (async):** `POST /orders` — create `PENDING` order, enqueue BullMQ job, return immediately; worker completes processing.
3. **Phase 3 (microservices):** three services + RabbitMQ — saga orchestration, outbox, idempotent consumers, retries/DLQ.

## Stack

- NestJS (TypeScript)
- PostgreSQL 16 (raw SQL via `pg`)
- Redis 7 + BullMQ
- Docker Compose: `api`, `worker`, `postgres`, `redis`

## Quick start — Phase 3 microservices (Docker)

```bash
docker compose -f docker-compose.microservices.yml up --build
```

| Service | URL |
|---------|-----|
| Order API | http://localhost:3001 |
| Inventory metrics/debug | http://localhost:3002 |
| Notification metrics | http://localhost:3003 |
| RabbitMQ management | http://localhost:15672 (guest/guest) |

```bash
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"productId":1,"quantity":1}'

./scripts/e2e-microservices.sh
```

**Full Phase 3 documentation:** [docs/PHASE3_GUIDE.md](./docs/PHASE3_GUIDE.md) — step-by-step flows, saga, outbox, idempotency, retries, experiments.

Quick reference: [docs/MICROSERVICES_ARCHITECTURE.md](./docs/MICROSERVICES_ARCHITECTURE.md)

## Quick start — Phase 1/2 monolith (Docker)

```bash
docker compose up --build
```

| Service | URL / port |
|---------|------------|
| API | http://localhost:3000 |
| Postgres | `localhost:5432` |
| Redis | `localhost:6379` |

Migrations run on API startup. Worker starts after API.

## Quick start (local)

```bash
docker compose up postgres redis -d

cp .env.example .env
npm install
npm run db:migrate

# Terminal 1 — API
npm run start:dev

# Terminal 2 — worker
npm run start:worker:dev
```

## API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/orders` | **Async** — `PENDING` + queue job, fast response |
| `POST` | `/orders/sync` | **Sync** — full transaction in request (Phase 1) |
| `POST` | `/orders/unsafe` | **Broken** — no lock (concurrency demo) |
| `GET` | `/metrics` | Queue depth, worker stats, inventory, pending orders |
| `POST` | `/metrics/reset` | Reset in-memory request latency counters |
| `GET` | `/debug/pg_locks` | Lock introspection |
| `GET` | `/debug/pg_stat_activity` | Active queries |
| `POST` | `/debug/reset-inventory` | Reset stock between experiments |

### Create order (async)

```bash
curl -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-key-123' \
  -d '{"productId": 1, "quantity": 1}'
# → { "orderId": 1, "status": "PENDING" }
```

### Metrics

```bash
curl http://localhost:3000/metrics | jq .
```

## Environment

| Variable | Default | Purpose |
|----------|---------|---------|
| `REDIS_HOST` / `REDIS_PORT` | `localhost` / `6379` | BullMQ connection |
| `WORKER_CONCURRENCY` | `2` | Parallel jobs per worker |
| `BULLMQ_JOB_ATTEMPTS` | `3` | Max retries |
| `BULLMQ_BACKOFF_DELAY_MS` | `1000` | Exponential backoff base |
| `SIMULATE_RANDOM_FAILURE` | `false` | 30% worker failures (Experiment 1) |
| `ARTIFICIAL_WORKER_DELAY_MS` | `0` | Slow worker / queue buildup (Experiment 3) |
| `ARTIFICIAL_TX_DELAY` | `false` | `pg_sleep(1)` in sync path |

Example — enable experiments:

```bash
SIMULATE_RANDOM_FAILURE=true ARTIFICIAL_WORKER_DELAY_MS=5000 docker compose up -d --build
```

## Load testing

Reset before each run:

```bash
curl -X POST http://localhost:3000/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id": 1, "stock": 100}'
curl -X POST http://localhost:3000/metrics/reset
```

### Compare sync vs async (k6, 500 VUs)

```bash
# Phase 1 — high request latency (blocking)
k6 run load-tests/k6-sync.js

# Phase 2 — low request latency, queue backlog
k6 run load-tests/k6-async.js
```

### autocannon

```bash
chmod +x load-tests/autocannon-*.sh
./load-tests/autocannon-sync.sh
./load-tests/autocannon-async.sh
```

While async test runs:

```bash
watch -n1 'curl -s http://localhost:3000/metrics | jq "{queue:.queue,pending:.database.pending_orders}"'
```

## Learning docs

- [docs/PHASE3_GUIDE.md](./docs/PHASE3_GUIDE.md) — **Phase 3 complete guide** (start here for microservices)
- [docs/MICROSERVICES_ARCHITECTURE.md](./docs/MICROSERVICES_ARCHITECTURE.md) — Phase 3 condensed reference
- [docs/REQUEST_FLOW.md](./docs/REQUEST_FLOW.md) — **request-level walkthrough** with curl examples and timelines
- [docs/ASYNC_ARCHITECTURE.md](./docs/ASYNC_ARCHITECTURE.md) — queue design, experiments, sync vs async
- [docs/CONCURRENCY.md](./docs/CONCURRENCY.md) — locking, races, unsafe endpoint

## Project layout

```
src/                    # Phase 1/2 monolith (sync + BullMQ async)
services/               # Phase 3 microservices
  order-service/
  inventory-service/
  notification-service/
shared/src/             # events, RabbitMQ, outbox, consumers
sql/                    # monolith migrations
load-tests/             # k6 + autocannon (sync, async, micro)
scripts/experiments/    # failure simulations
docs/
```

## Architecture constraints (intentional)

- Controller → Service → Queue → Worker → raw SQL
- No ORM, Kafka, RabbitMQ, CQRS, or DDD layers
- Separate `api` and `worker` containers to observe failures and retries
