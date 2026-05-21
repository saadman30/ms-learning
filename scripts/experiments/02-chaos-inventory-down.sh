#!/usr/bin/env bash
set -euo pipefail

GATEWAY="${GATEWAY_URL:-http://localhost:8080}"

echo "Simulating inventory downtime..."
if command -v docker >/dev/null; then
  docker compose exec -T inventory-service-1 \
    wget -qO- --post-data='{"inventoryDown":true}' --header='Content-Type: application/json' \
    http://127.0.0.1:3002/chaos 2>/dev/null || true
fi

echo "Place orders while inventory is down..."
for i in $(seq 1 10); do
  curl -s -X POST "$GATEWAY/orders" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: down-$i" \
    -d '{"productId":1,"quantity":1}' | jq -c '{orderId,status}' || true
done

echo "Queue backlog:"
curl -s http://localhost:8090/api | jq '.summary'

echo "Restore chaos flags..."
if command -v docker >/dev/null; then
  docker compose exec -T inventory-service-1 \
    wget -qO- --post-data='' http://127.0.0.1:3002/chaos/reset 2>/dev/null || true
fi
