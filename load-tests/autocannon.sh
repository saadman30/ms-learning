#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
CONNECTIONS="${CONNECTIONS:-500}"
DURATION="${DURATION:-300}"

echo "Load test → $GATEWAY_URL ($CONNECTIONS connections, ${DURATION}s)"
echo "Watch metrics: curl -s http://localhost:8090/api | jq .summary"

npx --yes autocannon \
  -c "$CONNECTIONS" \
  -d "$DURATION" \
  -m POST \
  -H 'content-type=application/json' \
  -b '{"productId":1,"quantity":1}' \
  "${GATEWAY_URL}/orders"
