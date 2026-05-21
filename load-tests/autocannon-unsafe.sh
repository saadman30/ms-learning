#!/usr/bin/env bash
# 500 concurrent connections, 500 total requests against unsafe endpoint
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:3000}"
PRODUCT_ID="${PRODUCT_ID:-1}"

echo "Resetting inventory for product $PRODUCT_ID..."
curl -s -X POST "$BASE_URL/debug/reset-inventory" \
  -H 'Content-Type: application/json' \
  -d "{\"product_id\": $PRODUCT_ID, \"stock\": 100}" > /dev/null

curl -s -X POST "$BASE_URL/metrics/reset" > /dev/null

echo "Running autocannon (500 connections) against POST /orders/unsafe ..."
npx --yes autocannon -c 500 -a 500 -m POST \
  -H 'Content-Type: application/json' \
  -b "{\"product_id\": $PRODUCT_ID, \"quantity\": 1}" \
  "$BASE_URL/orders/unsafe"

echo ""
echo "=== Metrics after unsafe run ==="
curl -s "$BASE_URL/metrics" | jq .
