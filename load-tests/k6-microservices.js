import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  vus: 100,
  duration: '30s',
  thresholds: {
    http_req_duration: ['p(95)<500'],
  },
};

const BASE = __ENV.ORDER_URL || 'http://localhost:3001';

export default function () {
  const key = `k6-${__VU}-${__ITER}`;
  const res = http.post(
    `${BASE}/orders`,
    JSON.stringify({ productId: 1, quantity: 1 }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
    },
  );

  check(res, {
    'status 201': (r) => r.status === 201,
    'fast response': (r) => r.timings.duration < 500,
  });

  sleep(0.1);
}

export function handleSummary(data) {
  return {
    stdout: JSON.stringify(
      {
        phase: 'microservices',
        http_req_duration_avg: data.metrics.http_req_duration?.values?.avg,
        http_reqs: data.metrics.http_reqs?.values?.count,
      },
      null,
      2,
    ),
  };
}
