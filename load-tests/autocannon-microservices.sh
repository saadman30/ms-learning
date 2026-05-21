#!/usr/bin/env bash
set -euo pipefail
URL="${ORDER_URL:-http://localhost:3001}"

echo "=== Microservices load test (POST /orders) ==="
npx autocannon -c 50 -d 20 -m POST \
  -H 'Content-Type: application/json' \
  -b '{"productId":1,"quantity":1}' \
  "${URL}/orders"

echo "=== Metrics snapshot ==="
curl -s "${URL}/metrics" | jq '{queues,consumer,outbox,database}'
