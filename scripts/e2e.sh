#!/usr/bin/env bash
set -euo pipefail

GATEWAY="${GATEWAY_URL:-http://localhost:8080}"

echo "== E2E =="

echo "1. Gateway health"
curl -sf "$GATEWAY/health" | jq .

echo "2. Create order via gateway"
RESP=$(curl -sf -X POST "$GATEWAY/orders" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: e2e-1' \
  -d '{"productId":1,"quantity":1}')
echo "$RESP" | jq .
ORDER_ID=$(echo "$RESP" | jq -r '.orderId')

echo "3. Poll order status"
for _ in $(seq 1 20); do
  STATUS=$(curl -sf "$GATEWAY/orders/$ORDER_ID" | jq -r '.status')
  echo "  status=$STATUS"
  [[ "$STATUS" == "CONFIRMED" || "$STATUS" == "FAILED" ]] && break
  sleep 1
done

echo "4. Metrics aggregation"
curl -sf http://localhost:8090/api | jq '.summary'

echo "E2E OK"
