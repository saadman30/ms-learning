#!/usr/bin/env bash
set -euo pipefail

ORDER_URL="${ORDER_URL:-http://localhost:3001}"
INV_URL="${INV_URL:-http://localhost:3002}"
NOTIF_URL="${NOTIF_URL:-http://localhost:3003}"

echo "=== Reset inventory ==="
curl -sf -X POST "$INV_URL/debug/reset-inventory" \
  -H 'Content-Type: application/json' \
  -d '{"product_id":1,"stock":100}' | jq .

KEY="e2e-$(date +%s)"
echo "=== Create order ($KEY) ==="
RESP=$(curl -sf -X POST "$ORDER_URL/orders" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $KEY" \
  -d '{"productId":1,"quantity":1}')
echo "$RESP" | jq .
ORDER_ID=$(echo "$RESP" | jq -r '.orderId')

STATUS=""
echo "=== Poll order until terminal state + notification ==="
for i in $(seq 1 30); do
  STATUS=$(curl -sf "$ORDER_URL/orders/$ORDER_ID" | jq -r '.status')
  NOTIF=$(curl -sf "$NOTIF_URL/metrics" | jq '.database.notifications.total')
  echo "  attempt $i: order=$STATUS notifications=$NOTIF"

  if [[ "$STATUS" == "CONFIRMED" || "$STATUS" == "FAILED" ]]; then
    if [[ "$NOTIF" -ge 1 ]]; then
      curl -sf "$ORDER_URL/orders/$ORDER_ID" | jq .
      curl -sf "$ORDER_URL/metrics" | jq '{orders:.database.orders_by_status,consumer:.consumer}'
      curl -sf "$INV_URL/metrics" | jq '{inventory:.database.inventory,consumer:.consumer}'
      curl -sf "$NOTIF_URL/metrics" | jq '.database.notifications'
      exit 0
    fi
  fi
  sleep 1
done

echo "Timeout (last status=$STATUS)"
exit 1
