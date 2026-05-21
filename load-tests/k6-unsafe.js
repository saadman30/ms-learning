import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const PRODUCT_ID = parseInt(__ENV.PRODUCT_ID || '1', 10);
const QUANTITY = parseInt(__ENV.QUANTITY || '1', 10);

export const options = {
  scenarios: {
    unsafe_burst: {
      executor: 'shared-iterations',
      vus: 500,
      iterations: 500,
      maxDuration: '2m',
    },
  },
  thresholds: {
    http_req_failed: ['rate<1'],
  },
};

export default function () {
  const res = http.post(
    `${BASE_URL}/orders/unsafe`,
    JSON.stringify({ product_id: PRODUCT_ID, quantity: QUANTITY }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(res, {
    'status is 201 or 4xx': (r) =>
      r.status === 201 || r.status === 400 || r.status === 409,
  });
  sleep(0.01);
}

export function handleSummary(data) {
  console.log('\n=== UNSAFE ENDPOINT SUMMARY ===');
  console.log(`http_req_duration avg: ${data.metrics.http_req_duration?.values?.avg}ms`);
  console.log(`http_req_failed rate: ${data.metrics.http_req_failed?.values?.rate}`);
  console.log(`iterations: ${data.metrics.iterations?.values?.count}`);
  return {};
}
