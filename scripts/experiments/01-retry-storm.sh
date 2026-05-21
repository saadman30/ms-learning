#!/usr/bin/env bash
# Demonstrates retry amplification when failures are high
set -euo pipefail

GATEWAY="${GATEWAY_URL:-http://localhost:8080}"

echo "Enabling retry-storm chaos profile..."
curl -s -X POST "$GATEWAY/chaos/enable-retry-storm" | jq .

echo "Firing burst traffic (background)..."
for i in $(seq 1 50); do
  curl -s -X POST "$GATEWAY/orders" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: storm-$i" \
    -d '{"productId":1,"quantity":1}' >/dev/null &
done
wait

echo "Check combined queue depth + retries:"
curl -s http://localhost:8090/api | jq '.summary, (.targets[] | select(.name|test("inventory")) | {name, queues: .data.queues, consumer: .data.consumer})'

echo "Reset chaos:"
curl -s -X POST "$GATEWAY/chaos/disable" | jq .
