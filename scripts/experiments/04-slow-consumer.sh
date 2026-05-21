#!/usr/bin/env bash
# Experiment 4: Slow inventory consumer — queue backlog + eventual consistency delay
set -euo pipefail

echo "=== Restart inventory with 10s artificial delay ==="
ARTIFICIAL_CONSUMER_DELAY_MS=10000 \
  docker compose -f docker-compose.microservices.yml up -d --build inventory-service

sleep 3
curl -s -X POST http://localhost:3001/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: exp4-slow' \
  -d '{"productId":1,"quantity":1}' | jq .

echo "Order status immediately (likely INVENTORY_REQUESTED):"
curl -s http://localhost:3001/orders/1 | jq '{id,status}'

echo "Poll until CONFIRMED (may take 10s+ per message):"
for i in $(seq 1 20); do
  STATUS=$(curl -s http://localhost:3001/orders/1 | jq -r '.status')
  echo "  t=$i status=$STATUS queue=$(curl -s http://localhost:3002/metrics | jq -r '.queues.main')"
  [[ "$STATUS" == "CONFIRMED" || "$STATUS" == "FAILED" ]] && break
  sleep 2
done
