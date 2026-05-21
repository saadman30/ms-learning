# Architecture — Production stress lab (resilience under load + chaos)

Event-driven microservices (order, inventory, notification) in a **controlled production simulation**: scaled replicas, API gateway, circuit breakers, retry storms, backpressure, chaos injection, reconciliation, and cross-service tracing.

## Architecture

```
Client
  │
  ▼
┌─────────────────┐  rate limit + traceId     ┌──────────────────────────────┐
│   API Gateway   │ ─────────────────────────► │ Order Service (×3 replicas)   │
│   :8080         │   round-robin              │  saga orchestrator + outbox   │
└────────┬────────┘                            └──────────────┬───────────────┘
         │                                                     │ OrderCreated
         │ metrics :8090                                       ▼
         ▼                                    ┌──────────────────────────────┐
┌─────────────────┐                           │ Inventory Service (×5 workers)│
│ Monitoring      │                           │  competing consumers          │
│ Dashboard       │                           └──────────────┬───────────────┘
└─────────────────┘                                          │ reserved/rejected
                                                             ▼
                                              ┌──────────────────────────────┐
                                              │ Notification Service (×3)     │
                                              └──────────────────────────────┘

RabbitMQ: learning.events + learning.retry + learning.dlx
          main queues + retry queues + DLQ per service
```

## Quick start

```bash
docker compose up --build
./scripts/e2e.sh
```

| Endpoint | URL |
|----------|-----|
| Create order (via gateway) | http://localhost:8080/orders |
| Order status | http://localhost:8080/orders/:id |
| Gateway metrics | http://localhost:8080/metrics |
| System dashboard | http://localhost:8090 |
| Aggregated JSON | http://localhost:8090/api |
| RabbitMQ UI | http://localhost:15672 |

## Reliability patterns (implemented)

| Pattern | Where | Purpose |
|---------|-------|---------|
| Exponential backoff + jitter | `shared/src/event-consumer.ts` | Reduce retry synchronization |
| Retry cap → DLQ | Consumer + `RABBITMQ_MAX_RETRIES` | Stop infinite retry loops |
| Circuit breaker | Gateway upstream, consumers, outbox publish | Stop cascading calls |
| Backpressure | Queue depth monitor + consumer throttle | Stability over throughput |
| Chaos engine | `shared/src/chaos-engine.ts` + `/chaos` APIs | Controlled failure injection |
| Event versioning | `DomainEvent.version` + `processed_events.event_version` | Out-of-order detection |
| Reconciliation | `ReconciliationRunner` on order + inventory | Fix stuck/orphan state |
| Token bucket rate limit | API Gateway | Entry-point overload protection |

## Chaos controls

```bash
# Enable retry-storm profile (gateway)
curl -X POST http://localhost:8080/chaos/enable-retry-storm

# Inventory down (from host via docker)
docker compose exec inventory-service-1 \
  wget -qO- --post-data='{"inventoryDown":true}' --header='Content-Type: application/json' \
  http://127.0.0.1:3002/chaos

# Reset
curl -X POST http://localhost:8080/chaos/disable
```

Environment variables (all services):

| Variable | Effect |
|----------|--------|
| `CHAOS_REQUEST_FAILURE_RATE` | HTTP/consumer random failures (0–1) |
| `CHAOS_DB_LATENCY_MS` | Random DB latency spikes |
| `CHAOS_RABBIT_PUBLISH_DELAY_MS` | Slow outbox publish |
| `CHAOS_INVENTORY_DOWN` | Inventory consumers always fail |
| `SIMULATE_RANDOM_FAILURE` | Legacy 30% failure toggle |

## Load testing

```bash
# Normal burst (500–600 VUs, 5+ min ramp)
k6 run load-tests/k6.js

# Chaos mode
CHAOS_MODE=true k6 run load-tests/k6.js

chmod +x load-tests/autocannon.sh
./load-tests/autocannon.sh
```

While load runs:

```bash
watch -n1 'curl -s http://localhost:8090/api | jq .summary'
```

## Experiments

| Script | Lesson |
|--------|--------|
| `01-retry-storm.sh` | Retries amplify load during outages |
| `02-chaos-inventory-down.sh` | Queue buildup + eventual drain |
| `03-slow-consumer-backpressure.sh` | Throughput ≠ stability |

## Observability

Structured logs include: `serviceName`, `eventId`, `correlationId`, `traceId`, `status`, `latencyMs`.

Trace propagation: `x-trace-id` + `x-correlation-id` from gateway through events.

`GET /metrics` on every service returns queue depth, retry/DLQ counts, circuit state, backpressure, order distribution.

## Key lessons

1. Failures are normal — design for them, do not treat as edge cases
2. Retries can collapse a recovering system (retry storm)
3. Backpressure protects brokers and databases under spikes
4. Observability is mandatory — you cannot debug what you cannot correlate
5. Scaling replicas exposes races, duplicates, and uneven queue consumption
6. Reconciliation assumes inconsistency will happen

## Related docs

- [PHASE4_GUIDE.md](./PHASE4_GUIDE.md) — full walkthrough
- [PHASE4_DEBUGGING.md](./PHASE4_DEBUGGING.md) — distributed failure debugging
