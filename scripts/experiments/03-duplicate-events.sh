#!/usr/bin/env bash
# Experiment 3: Publish the same OrderCreated event multiple times (same eventId)
set -euo pipefail

ORDER_ID="${1:-1}"
EVENT_ID="${2:-11111111-1111-4111-8111-111111111111}"
CORRELATION_ID="${3:-22222222-2222-4222-8222-222222222222}"

PAYLOAD=$(cat <<EOF
{"eventId":"$EVENT_ID","eventType":"OrderCreated","correlationId":"$CORRELATION_ID","timestamp":"2026-01-01T00:00:00.000Z","payload":{"orderId":$ORDER_ID,"productId":1,"quantity":1}}
EOF
)

echo "Publishing same OrderCreated 3x (eventId=$EVENT_ID)"
for n in 1 2 3; do
  node scripts/publish-event.js order.created "$PAYLOAD"
  echo "  sent $n"
done

sleep 2
echo "Inventory consumer metrics (expect idempotent_skips >= 2):"
curl -s http://localhost:3002/metrics | jq '.consumer'
