#!/usr/bin/env bash
set -euo pipefail

GATEWAY="${GATEWAY_URL:-http://localhost:8080}"

echo "Burst orders to build backlog (set ARTIFICIAL_CONSUMER_DELAY_MS on notification replicas to amplify)..."
for i in $(seq 1 30); do
  curl -s -X POST "$GATEWAY/orders" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: slow-$i" \
    -d '{"productId":1,"quantity":1}' >/dev/null &
done
wait

echo "Backpressure snapshot:"
curl -s http://localhost:8090/api | jq '[.targets[] | select(.data.backpressure != null) | {name, backpressure: .data.backpressure, queues: .data.queues}]'
