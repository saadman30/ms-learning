#!/usr/bin/env bash
# Enable 30% simulated failures on inventory consumer (retries + DLQ)
set -euo pipefail

SIMULATE_RANDOM_FAILURE=true \
  docker compose -f docker-compose.microservices.yml up -d --build inventory-service

echo "Inventory service restarted with SIMULATE_RANDOM_FAILURE=true"
echo "Create orders and watch: docker compose -f docker-compose.microservices.yml logs -f inventory-service"
echo "Metrics: curl -s http://localhost:3002/metrics | jq '.consumer'"
