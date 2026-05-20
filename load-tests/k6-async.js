import http from 'k6/http';
import { check, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const PRODUCT_ID = parseInt(__ENV.PRODUCT_ID || '1', 10);
const QUANTITY = parseInt(__ENV.QUANTITY || '1', 10);

export const options = {
  scenarios: {
    async_burst: {
      executor: 'shared-iterations',
      vus: 500,
      iterations: 500,
      maxDuration: '3m',
    },
  },
};

export default function () {
  const res = http.post(
    `${BASE_URL}/orders`,
    JSON.stringify({ productId: PRODUCT_ID, quantity: QUANTITY }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4(),
      },
    },
  );

  check(res, {
    'status is 201': (r) => r.status === 201,
    'response is PENDING': (r) => {
      try {
        const body = JSON.parse(r.body);
        return body.status === 'PENDING';
      } catch {
        return false;
      }
    },
  });
  sleep(0.01);
}

export function handleSummary(data) {
  console.log('\n=== ASYNC ENDPOINT (Phase 2) ===');
  console.log(
    `http_req_duration avg: ${data.metrics.http_req_duration?.values?.avg}ms`,
  );
  console.log(
    `http_req_duration p95: ${data.metrics.http_req_duration?.values?.['p(95)']}ms`,
  );
  console.log(
    `http_req_failed rate: ${data.metrics.http_req_failed?.values?.rate}`,
  );
  console.log(
    '\nAfter test: curl http://localhost:3000/metrics | jq .queue,.database,.worker',
  );
  return {};
}
