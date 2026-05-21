import http from 'k6/http';
import { check, sleep } from 'k6';

const GATEWAY = __ENV.GATEWAY_URL || 'http://localhost:8080';
const CHAOS = __ENV.CHAOS_MODE === 'true';

export const options = {
  scenarios: {
    burst: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: CHAOS ? 800 : 500 },
        { duration: '5m', target: CHAOS ? 1000 : 600 },
        { duration: '30s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.5'],
  },
};

export default function () {
  const key = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${GATEWAY}/orders`,
    JSON.stringify({ productId: 1, quantity: 1 }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
        'x-correlation-id': key,
      },
      timeout: '30s',
    },
  );

  check(res, {
    'created or rate limited': (r) =>
      r.status === 201 || r.status === 429 || r.status === 503,
  });

  sleep(CHAOS ? 0.02 : 0.05);
}

export function handleSummary(data) {
  return {
    stdout: JSON.stringify(
      {
        chaos: CHAOS,
        http_req_duration_avg: data.metrics.http_req_duration?.values?.avg,
        http_req_duration_p95: data.metrics.http_req_duration?.values?.['p(95)'],
        http_req_failed_rate: data.metrics.http_req_failed?.values?.rate,
        http_reqs: data.metrics.http_reqs?.values?.count,
      },
      null,
      2,
    ),
  };
}
