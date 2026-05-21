# Guide — Resilient distributed systems under stress

This guide walks through the stress lab: order → inventory → notification over RabbitMQ, engineered to teach **production failure modes** — not new features.

**Condensed reference:** [PHASE4_ARCHITECTURE.md](./PHASE4_ARCHITECTURE.md)  
**When things break:** [PHASE4_DEBUGGING.md](./PHASE4_DEBUGGING.md)

Saga, outbox, and idempotency fundamentals are documented on the Phase 3 branch.

---

## 1. Boot the stack

```bash
docker compose up --build
```

Wait until gateway responds:

```bash
curl http://localhost:8080/health
./scripts/e2e.sh
```

### Service map

| Component | Replicas | Internal port |
|-----------|----------|---------------|
| api-gateway | 1 | 8080 (published) |
| order-service | 3 | 3001 |
| inventory-service | 5 | 3002 |
| notification-service | 3 | 3003 |
| monitoring-dashboard | 1 | 8090 (published) |

All replicas share one broker and one DB per bounded context — realistic “scale stateless app, share data tier” pattern.

---

## 2. API Gateway

Responsibilities:

1. **Routing** — round-robin across `ORDER_SERVICE_URLS`
2. **Rate limiting** — token bucket (`GATEWAY_RATE_LIMIT_CAPACITY` / `REFILL`)
3. **Validation** — `CreateOrderDto` class-validator
4. **Tracing** — generates/propagates `x-correlation-id` + `x-trace-id`
5. **Circuit breaker** — opens when order replicas fail repeatedly

### Create order through gateway

```bash
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: phase4-1' \
  -H 'x-correlation-id: lab-1' \
  -H 'x-trace-id: trace-lab-1' \
  -d '{"productId":1,"quantity":1}'
```

Poll status (gateway proxies GET):

```bash
watch -n1 'curl -s http://localhost:8080/orders/1 | jq "{id,status,saga}"'
```

### Observe gateway metrics

```bash
curl -s http://localhost:8080/metrics | jq .
```

Watch `rate_limiter.availableTokens` during load — when exhausted, clients receive **429**.

---

## 3. Competing consumers & horizontal scale

Five inventory containers attach to **one queue** (`inventory-service.events`). RabbitMQ delivers messages to whichever consumer is ready — **competing consumers**.

What to observe under `k6 run load-tests/k6.js`:

- `queues.consumers` ≈ 5 on inventory metrics
- Uneven `processed_events` counts per replica (normal)
- `idempotent_skips` may rise — duplicate delivery pressure

```bash
curl -s http://localhost:8090/api | jq '[.targets[] | select(.name|startswith("inventory")) | {name, processed:.data.consumer.processed_events}]'
```

**Lesson:** Scaling workers increases throughput but also increases duplicate-processing probability — idempotency is not optional.

---

## 4. RabbitMQ production behavior

Topology (unchanged exchange names, enhanced behavior):

```
learning.events (topic)
    ├── order-service.events
    ├── inventory-service.events
    └── notification-service.events

learning.retry (topic)
    ├── *.events.retry  → dispatcher (backoff+jitter) → republish

learning.dlx (topic)
    └── *.events.dlq
```

### Retry flow

1. Handler throws → increment `x-retry-count` → publish to retry queue
2. Retry dispatcher sleeps `base * 2^n + random jitter`
3. Republish to `learning.events` with original routing key
4. After `RABBITMQ_MAX_RETRIES` (default 5) → **DLQ**

### Metrics to watch

```bash
curl -s http://localhost:8090/api | jq '.summary.combined_queue_depth'
```

---

## 5. Retry storm experiment

**Goal:** See how retries multiply load during partial outage.

```bash
./scripts/experiments/01-retry-storm.sh
```

Or manually:

```bash
curl -X POST http://localhost:8080/chaos/enable-retry-storm
k6 run --vus 200 --duration 60s load-tests/k6.js
```

Watch:

- `consumer.retries` spike on inventory/order
- `queues.retry` grows faster than `main` drains
- Gateway `failure_rate` increases; circuit may open

**Fix:**

```bash
curl -X POST http://localhost:8080/chaos/disable
```

**Lesson:** Without jitter + caps, retries synchronize (thundering herd). With caps, messages eventually land in DLQ — system degrades but does not infinite-loop.

---

## 6. Circuit breaker

Implemented for:

| Layer | Name |
|-------|------|
| Gateway → Order HTTP | `order-service-upstream` |
| Event consumers | `*-consumer` |
| Outbox → RabbitMQ | `rabbitmq-publish` |

States: `CLOSED` → `OPEN` (fast-fail) → `HALF_OPEN` (probe) → `CLOSED`

```bash
curl -s http://localhost:8090/api | jq '[.targets[] | select(.data.circuit_breaker) | {name, circuit:.data.circuit_breaker}]'
```

Enable chaos until OPEN, then disable and watch recovery (~15s).

---

## 7. Backpressure

`BackpressureMonitor` checks `main + retry` depth vs `BACKPRESSURE_MAX_QUEUE_DEPTH` (default 80).

When exceeded:

- Consumer sleeps `BACKPRESSURE_THROTTLE_MS` (750ms default)
- `backpressure_pauses` metric increments

```bash
./scripts/experiments/03-slow-consumer-backpressure.sh
```

**Lesson:** Throughput without stability controls leads to broker memory growth and GC pauses — backpressure trades latency for survival.

---

## 8. Chaos engine

Runtime toggles via HTTP or environment:

```bash
curl http://localhost:8080/chaos
curl -X POST http://localhost:8080/chaos -H 'Content-Type: application/json' \
  -d '{"requestFailureRate":0.3,"dbLatencySpikeMs":1500}'
```

| Toggle | Effect |
|--------|--------|
| `requestFailureRate` | Random handler/gateway failures |
| `dbLatencySpikeMs` | Slow queries |
| `rabbitPublishDelayMs` | Outbox publish delay |
| `inventoryDown` | Inventory always fails → retry buildup |

Inventory down experiment:

```bash
./scripts/experiments/02-chaos-inventory-down.sh
```

---

## 9. Event ordering & versioning

Events now include `version` (schema version). `processed_events.event_version` stores highest seen version.

If an older duplicate arrives after a newer one was processed → `out_of_order_skips` increments (message acked, no double side-effect).

---

## 10. Reconciliation jobs

Background runner every `RECONCILIATION_INTERVAL_MS` (30s):

**Order service**

- Stuck `INVENTORY_REQUESTED` > 2 min → re-insert `OrderCreated` outbox event
- `PENDING` > 5 min → mark `FAILED`

**Inventory service**

- Reservations > 15 min → release stock + delete reservation

Logs: `"Reconciliation fixed inconsistencies"` when `fixed > 0`.

**Lesson:** Production assumes inconsistency; batch reconciliation is normal operations.

---

## 11. Observability

### Structured logging

Every log line is JSON with `serviceName`, `timestamp`, and when available: `eventId`, `correlationId`, `traceId`, `status`, `latencyMs`.

### Metrics endpoints

| Service | Path |
|---------|------|
| Gateway | http://localhost:8080/metrics |
| Dashboard | http://localhost:8090/api |

Key fields: `queues.consumer_lag`, `consumer.retry_rate`, `consumer.p95_processing_time_ms`, `database.orders_by_status`.

### Load tests

```bash
# 500–1000 VU ramp, ~6 minutes
k6 run load-tests/k6.js

# Sustained autocannon (5 min default)
chmod +x load-tests/autocannon.sh
./load-tests/autocannon.sh
```

Compare normal vs chaos:

```bash
curl -X POST http://localhost:8080/chaos/enable-retry-storm
CHAOS_MODE=true k6 run load-tests/k6.js
```

---

## 12. Success criteria checklist

- [ ] Run 500+ concurrent clients through gateway without manual restarts
- [ ] Observe retry queue growth under chaos, then recovery after disable
- [ ] See circuit breaker OPEN and return to CLOSED
- [ ] Correlate one order across services using `x-trace-id`
- [ ] Explain DLQ vs retry vs idempotent skip from metrics alone
- [ ] Watch reconciliation fix a stuck saga (optional: pause inventory >2min)

---

## Project layout (Phase 4 additions)

```
services/api-gateway/          # entry point, rate limit, breaker
services/monitoring-dashboard/ # aggregated metrics UI
shared/src/
  circuit-breaker.ts
  chaos-engine.ts
  backpressure.ts
  reconciliation-runner.ts
  tracing.middleware.ts
docker-compose.yml
docs/PHASE4_*.md
load-tests/k6.js
scripts/experiments/01-03-*.sh
```

---

## Next steps

- Tune `BACKPRESSURE_MAX_QUEUE_DEPTH` and watch stability change
- Read [PHASE4_DEBUGGING.md](./PHASE4_DEBUGGING.md) while reproducing a failure
