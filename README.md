# Distributed Systems Learning Lab — Phase 3 Microservices

Event-driven microservices with **NestJS**, **PostgreSQL** (one DB per service), and **RabbitMQ**. Learn sagas, outbox, idempotency, retries, DLQ, and eventual consistency.

Earlier phases (sync monolith, async BullMQ worker) live on other branches.

## Stack

- NestJS (TypeScript), raw SQL via `pg`
- RabbitMQ (topic exchange, retry queues, DLQ)
- Docker Compose: 3 services + 3 Postgres instances + RabbitMQ

## Quick start

```bash
docker compose up --build
./scripts/e2e-microservices.sh
```

| Service | URL |
|---------|-----|
| Order API | http://localhost:3001 |
| Inventory (metrics, reset stock) | http://localhost:3002 |
| Notification (metrics) | http://localhost:3003 |
| RabbitMQ management | http://localhost:15672 (guest/guest) |

### Create an order

```bash
curl -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"productId":1,"quantity":1}'

# Poll eventual consistency
watch -n1 'curl -s http://localhost:3001/orders/1 | jq "{id,status,saga}"'
```

### Reset inventory between experiments

```bash
curl -X POST http://localhost:3002/debug/reset-inventory \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":100}'
```

## API

| Service | Method | Path | Description |
|---------|--------|------|-------------|
| order | `POST` | `/orders` | Create order, start saga |
| order | `GET` | `/orders/:id` | Order + saga state |
| order | `GET` | `/metrics` | Queues, outbox, consumer stats |
| inventory | `GET` | `/metrics` | Stock, reservations, queues |
| inventory | `POST` | `/debug/reset-inventory` | Reset product stock |
| notification | `GET` | `/metrics` | Notifications sent, queues |

## Documentation

- **[docs/PHASE3_GUIDE.md](./docs/PHASE3_GUIDE.md)** — complete guide (start here)
- **[docs/SAGA_GUIDE.md](./docs/SAGA_GUIDE.md)** — saga pattern deep dive
- **[docs/MICROSERVICES_ARCHITECTURE.md](./docs/MICROSERVICES_ARCHITECTURE.md)** — condensed reference

## Failure experiments

```bash
./scripts/experiments/01-inventory-down.sh
./scripts/experiments/02-rabbitmq-down.sh
./scripts/experiments/03-duplicate-events.sh
./scripts/experiments/04-slow-consumer.sh
./scripts/experiments/05-enable-random-failures.sh
```

## Load testing

```bash
k6 run load-tests/k6-microservices.js
./load-tests/autocannon-microservices.sh
```

## Local development (without full compose)

```bash
docker compose up rabbitmq postgres-order postgres-inventory postgres-notification -d

cp .env.example .env
npm install
npm run build
npm run db:migrate:all

# Per-service (set DATABASE_* / RABBITMQ_* per .env.example)
npm run start:order:dev
```

## Environment

| Variable | Default | Purpose |
|----------|---------|---------|
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | `localhost` / `5672` | Broker |
| `RABBITMQ_MAX_RETRIES` | `3` | Before DLQ |
| `RABBITMQ_BACKOFF_BASE_MS` | `1000` | Retry backoff base |
| `SIMULATE_RANDOM_FAILURE` | `false` | 30% consumer failures |
| `ARTIFICIAL_CONSUMER_DELAY_MS` | `0` | Slow consumer lab |
| `NOTIFICATION_DELAY_MS` | `500` | Simulated notification latency |
| `OUTBOX_POLL_INTERVAL_MS` | `500` | Outbox publisher interval |

## Project layout

```
shared/src/              # Events, RabbitMQ, outbox, consumer framework
services/
  order-service/         # Saga orchestrator, HTTP API
  inventory-service/     # Stock reservation
  notification-service/  # Async fan-out
scripts/
  migrate-service.js     # Per-DB migrations
  experiments/           # Failure simulations
  e2e-microservices.sh
load-tests/
docs/
```

## Architecture

```
Client → Order Service → RabbitMQ → Inventory Service → RabbitMQ → Order Service
                                                              ↓
                                                    Notification Service
```

No shared databases. No distributed transactions. Coordination via messages only.
