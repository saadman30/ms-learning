#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:3000}"
CONNECTIONS="${CONNECTIONS:-500}"
DURATION="${DURATION:-30}"

echo "=== Phase 2: ASYNC POST /orders (${CONNECTIONS} connections, ${DURATION}s) ==="
npx --yes autocannon -c "$CONNECTIONS" -d "$DURATION" -m POST \
  -H "Content-Type: application/json" \
  -b '{"productId":1,"quantity":1}' \
  "${BASE_URL}/orders"

echo ""
echo "Check backlog: curl -s ${BASE_URL}/metrics | jq '.queue, .database.pending_orders'"
