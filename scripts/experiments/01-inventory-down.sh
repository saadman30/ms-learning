#!/usr/bin/env bash
# Experiment 1: Stop inventory service and observe queue buildup + retries
set -euo pipefail

echo "=== Stopping inventory-service ==="
docker compose -f docker-compose.microservices.yml stop inventory-service

echo "=== Creating orders (inventory consumer offline) ==="
for i in $(seq 1 5); do
  curl -s -X POST http://localhost:3001/orders \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: exp1-$i" \
    -d '{"productId":1,"quantity":1}' | jq -c .
done

echo "=== Order service metrics (outbox backlog expected) ==="
curl -s http://localhost:3001/metrics | jq '{outbox,queues,database}'

echo "=== RabbitMQ management UI: http://localhost:15672 (guest/guest) ==="
echo "=== Restart inventory: docker compose -f docker-compose.microservices.yml start inventory-service ==="
