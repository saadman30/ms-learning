#!/usr/bin/env bash
# Experiment 2: Stop RabbitMQ — outbox backlog grows, publish fails gracefully
set -euo pipefail

echo "=== Stopping RabbitMQ ==="
docker compose -f docker-compose.microservices.yml stop rabbitmq

echo "=== Creating order (DB commit succeeds, outbox stays unpublished) ==="
curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: exp2-rabbit-down' \
  -d '{"productId":1,"quantity":1}' | jq .

sleep 2
echo "=== Order metrics — outbox backlog ==="
curl -s http://localhost:3001/metrics | jq '.outbox'

echo "=== Restart RabbitMQ — outbox publisher drains ==="
echo "docker compose -f docker-compose.microservices.yml start rabbitmq"
