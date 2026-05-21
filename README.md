# Core Monolith — Inventory & Orders Learning Lab

A deliberately small NestJS + PostgreSQL service to study **transactions**, **row locking**, **race conditions**, and **failure modes** before distributed systems.

Two order endpoints contrast broken vs correct behavior under **500 concurrent requests**.

## Stack

- NestJS (TypeScript)
- PostgreSQL 16
- `pg` (raw SQL only — no ORM)
- Docker Compose

## Quick start (Docker)

```bash
docker compose up --build
```

- API: http://localhost:3000
- Postgres: `localhost:5432` (user/pass/db: `postgres` / `postgres` / `core_monolith`)

Migrations and seed run automatically on container start.

## Quick start (local)

```bash
# Terminal 1 — database only
docker compose up postgres

# Terminal 2 — app
cp .env.example .env
npm install
npm run db:migrate
npm run start:dev
```

## API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/orders` | **Safe** — transaction + `SELECT ... FOR UPDATE` |
| `POST` | `/orders/unsafe` | **Broken** — no transaction, no lock |
| `GET` | `/metrics` | Runtime + DB inventory snapshot |
| `POST` | `/metrics/reset` | Reset in-memory counters |
| `GET` | `/debug/pg_locks` | PostgreSQL lock introspection |
| `GET` | `/debug/pg_stat_activity` | Active queries / waits |
| `POST` | `/debug/reset-inventory` | Reset stock between experiments |

### Create order

```bash
# Safe
curl -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-key-123' \
  -d '{"product_id": 1, "quantity": 1}'

# Unsafe (intentionally racy)
curl -X POST http://localhost:3000/orders/unsafe \
  -H 'Content-Type: application/json' \
  -d '{"product_id": 1, "quantity": 1}'
```

### Metrics

```bash
curl http://localhost:3000/metrics | jq .
```

## Environment

| Variable | Default | Purpose |
|----------|---------|---------|
| `ARTIFICIAL_TX_DELAY` | `false` | When `true`, runs `pg_sleep(1)` inside safe transactions |

Enable for lock-contention experiments:

```bash
ARTIFICIAL_TX_DELAY=true docker compose up --build
```

## Load testing

**Before each run**, reset stock and metrics:

```bash
curl -X POST http://localhost:3000/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id": 1, "stock": 100}'

curl -X POST http://localhost:3000/metrics/reset
```

### k6 (500 VUs, 500 iterations)

Install: https://k6.io/docs/get-started/installation/

```bash
# Unsafe — expect overselling / constraint failures / inconsistent totals
k6 run load-tests/k6-unsafe.js

# Safe — expect at most 100 successful orders if stock=100, quantity=1
k6 run load-tests/k6-safe.js

# With artificial lock delay
ARTIFICIAL_TX_DELAY=true docker compose up -d --build
k6 run load-tests/k6-safe.js
```

Optional env: `BASE_URL`, `PRODUCT_ID`, `QUANTITY`.

### autocannon

```bash
chmod +x load-tests/autocannon-*.sh
./load-tests/autocannon-unsafe.sh
./load-tests/autocannon-safe.sh
```

Watch app logs for `[tx] transaction start`, `lock acquired`, `commit` / `rollback`.

During safe + delay tests, in another terminal:

```bash
curl http://localhost:3000/debug/pg_locks | jq .
curl http://localhost:3000/debug/pg_stat_activity | jq .
```

## Expected results

**Unsafe (`POST /orders/unsafe`)** with 500 concurrent requests for `quantity: 1` and `stock: 100`:

- More than 100 orders may be attempted; many succeed before stock hits 0
- Some requests fail with `409` (CHECK constraint) or `400` (late insufficient stock)
- `GET /metrics` → `database.order_count` can exceed remaining stock logic

**Safe (`POST /orders`)** with same load:

- At most 100 orders for that product (if stock was 100)
- Remaining stock ≥ 0 always
- Higher latency when `ARTIFICIAL_TX_DELAY=true` due to lock queueing

## Project layout

```
src/
  database/     # pg Pool + connection retry
  orders/       # unsafe vs safe SQL flows
  metrics/      # in-memory counters + DB snapshot
  debug/        # pg_locks, reset inventory
sql/            # schema + seed
load-tests/     # k6 + autocannon scripts
docs/           # CONCURRENCY.md deep dive
```

## Learning doc

See [docs/CONCURRENCY.md](./docs/CONCURRENCY.md) for race conditions, locking, isolation, and unsafe vs safe comparison.

## Architecture constraints (intentional)

- Controller → Service → raw SQL
- No ORM, repositories, CQRS, queues, or DDD layers

This keeps the experiment focused on **database behavior**.
