# Distributed Systems Stress Lab

A NestJS learning environment for **resilience under failure and load**: scaled microservices, API gateway, RabbitMQ sagas, circuit breakers, chaos injection, backpressure, retry storms, and distributed tracing.

Earlier phases (sync monolith, BullMQ async, single-replica microservices) live on other branches.

## Stack

- NestJS (TypeScript)
- PostgreSQL 16 per service (raw SQL via `pg`)
- RabbitMQ (events, retry queues, DLQ)
- Docker Compose (gateway + 11 app replicas)

## Quick start

```bash
docker compose up --build
```

| Service | URL |
|---------|-----|
| API Gateway (create order) | http://localhost:8080/orders |
| Monitoring dashboard | http://localhost:8090 |
| RabbitMQ management | http://localhost:15672 (guest/guest) |

```bash
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"productId":1,"quantity":1}'

./scripts/e2e.sh
k6 run load-tests/k6.js
```

## Documentation

- [docs/PHASE4_GUIDE.md](./docs/PHASE4_GUIDE.md) — full walkthrough
- [docs/PHASE4_ARCHITECTURE.md](./docs/PHASE4_ARCHITECTURE.md) — condensed reference
- [docs/PHASE4_DEBUGGING.md](./docs/PHASE4_DEBUGGING.md) — distributed failure debugging

## Chaos & experiments

```bash
curl -X POST http://localhost:8080/chaos/enable-retry-storm
./scripts/experiments/01-retry-storm.sh
curl -X POST http://localhost:8080/chaos/disable
```

## Load testing

```bash
k6 run load-tests/k6.js
CHAOS_MODE=true k6 run load-tests/k6.js
chmod +x load-tests/autocannon.sh && ./load-tests/autocannon.sh
```

Watch backlog: `watch -n1 'curl -s http://localhost:8090/api | jq .summary'`

## Local build (without Docker)

```bash
npm install
npm run build
npm run start:gateway
```

## Project layout

```
services/
  api-gateway/
  order-service/
  inventory-service/
  notification-service/
  monitoring-dashboard/
shared/src/             # events, RabbitMQ, outbox, chaos, circuit breaker
load-tests/
scripts/experiments/
docs/
docker-compose.yml
Dockerfile.microservice
```

## Architecture constraints (intentional)

- Controller → Service → RabbitMQ → Consumer → raw SQL
- No Kubernetes, Kafka, ORM, or orchestration platforms
- Focus on failure modes, not business features
