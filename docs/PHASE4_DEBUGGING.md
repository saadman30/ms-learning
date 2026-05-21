# Debugging distributed failures

Use this guide when something “looks broken” under load or chaos. The goal is **correlation-first debugging**: follow one request across gateway → services → queues → DB.

## 1. Start from the entry point

Always begin at the gateway:

```bash
curl -s http://localhost:8080/metrics | jq '{requests,circuit_breaker,rate_limiter,chaos}'
```

| Signal | Meaning |
|--------|---------|
| `rate_limited` rising | Gateway token bucket rejecting traffic |
| `circuit_breaker.state: OPEN` | Upstream order replicas failing — gateway stops calling |
| `failure_rate` high with chaos off | Real defect or resource exhaustion |

## 2. Correlate with trace + correlation IDs

Create an order with explicit IDs:

```bash
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -H 'x-correlation-id: debug-001' \
  -H 'x-trace-id: trace-001' \
  -H 'Idempotency-Key: debug-001' \
  -d '{"productId":1,"quantity":1}'
```

Search logs (Docker):

```bash
docker compose logs 2>&1 \
  | grep 'debug-001' | jq -c '{svc:.serviceName,msg:.message,status,st}'
```

You should see the same `correlationId` / `traceId` in order, inventory, notification, and outbox publish logs.

## 3. Queue triage (RabbitMQ)

Open http://localhost:15672 or use metrics:

```bash
curl -s http://localhost:8090/api | jq '[.targets[] | {name, main:.data.queues.main, retry:.data.queues.retry, dlq:.data.queues.dlq}]'
```

| Pattern | Likely cause |
|---------|----------------|
| `main` grows, `retry` flat | Consumers slow/down — check inventory/notification chaos |
| `retry` grows fast | Retry storm — reduce `CHAOS_REQUEST_FAILURE_RATE` or fix root error |
| `dlq` grows | Poison messages or exceeded `RABBITMQ_MAX_RETRIES` — inspect DLQ payload |
| `main` flat, orders stuck `INVENTORY_REQUESTED` | Outbox not publishing — check `circuit_breaker.publish` |

## 4. Retry storm checklist

Symptoms: CPU high, queue retry depth spikes, success rate collapses.

1. Confirm chaos: `curl -s http://localhost:8080/chaos`
2. Disable: `curl -X POST http://localhost:8080/chaos/disable`
3. Check retry rate: `curl -s http://localhost:8090/api | jq '.targets[].data.consumer.retries'`
4. Verify backoff is working — logs should show `retry_wait` with increasing `backoffMs` + jitter
5. If DLQ still filling, lower load and drain retry queue before re-enabling chaos

**Lesson:** Retries multiply work. A 35% failure rate with 5 retries can produce **>1× traffic amplification** on downstream services.

## 5. Circuit breaker OPEN

When breaker opens:

- Gateway returns **503** quickly (fail-fast)
- Consumer logs show `circuitState: OPEN`
- Metrics: `circuit_breaker.state`

Recovery:

1. Fix root cause (DB, inventory down, broker)
2. Wait `CIRCUIT_BREAKER_OPEN_MS` (default 12–15s)
3. Half-open probes succeed → CLOSED

Force understanding:

```bash
curl -X POST http://localhost:8080/chaos/enable-retry-storm
# watch circuit_breaker.state transition OPEN → HALF_OPEN → CLOSED after disable
curl -X POST http://localhost:8080/chaos/disable
```

## 6. Backpressure / slow consumers

Check:

```bash
curl -s http://localhost:8090/api | jq '[.targets[] | select(.data.backpressure) | {name, bp:.data.backpressure, q:.data.queues}]'
```

If `paused: true` and `throttle_activations` increase, the system is **intentionally slowing** consumption because `main + retry` depth exceeded `BACKPRESSURE_MAX_QUEUE_DEPTH`.

Mitigations (experiments):

- Reduce ingress: lower k6 VUs or gateway rate limit
- Scale consumers (already 5 inventory + 3 notification in compose)
- Remove `ARTIFICIAL_CONSUMER_DELAY_MS`

## 7. Stuck orders & reconciliation

Orders in `INVENTORY_REQUESTED` > 2 minutes:

```bash
curl -s http://localhost:8090/api | jq '.targets[] | select(.name|startswith("order")) | .data.database.orders_by_status'
```

Reconciliation jobs (automatic every 30s):

- Re-emit `OrderCreated` for stuck saga rows
- Mark ancient `PENDING` as `FAILED`

Manual trigger: restart order replica or watch logs for `reconciled`.

Inventory orphan reservations:

- `inventory` reconciliation releases stock for reservations older than 15 minutes

## 8. Idempotency vs duplicates

| Metric | Meaning |
|--------|---------|
| `idempotent_skips` high | Duplicate deliveries — **healthy** if skips increase under load |
| `out_of_order_skips` | Older event version arrived after newer — versioning working |
| DLQ + low skips | True processing errors — inspect `x-dead-letter-reason` |

Test duplicate publish:

```bash
node scripts/publish-event.js order.created '{"eventId":"...","eventType":"OrderCreated",...}'
```

## 9. Horizontal scaling issues

| Symptom | Explanation |
|---------|-------------|
| Uneven queue consumption | Competing consumers — normal with prefetch |
| Duplicate reservation attempts | Idempotency + UNIQUE on `reservations.order_id` |
| Same idempotency key, different replicas | Shared Postgres — safe |

## 10. Comparison workflow: normal vs chaos

```bash
# Baseline
k6 run load-tests/k6.js
curl -s http://localhost:8080/metrics | jq .latency > /tmp/baseline.json

# Chaos
curl -X POST http://localhost:8080/chaos/enable-retry-storm
CHAOS_MODE=true k6 run load-tests/k6.js
curl -s http://localhost:8080/metrics | jq .latency > /tmp/chaos.json

diff /tmp/baseline.json /tmp/chaos.json
curl -X POST http://localhost:8080/chaos/disable
```

Document: p95 latency, `combined_queue_depth`, `retry_rate`, `dlq` counts.

## Quick reference commands

```bash
docker compose ps
docker compose logs -f api-gateway order-service-1 inventory-service-1
curl -s http://localhost:8090/api | jq .summary
curl -s http://localhost:15672/api/queues  # guest/guest (from host if port mapped)
```
