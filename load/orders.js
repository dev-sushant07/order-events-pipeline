import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://localhost:3000';

export const options = {
  stages: [
    { duration: '10s', target: 50 },
    { duration: '40s', target: 50 },
    { duration: '10s', target: 0 },
  ],
  thresholds: { http_req_failed: ['rate<0.01'], http_req_duration: ['p(95)<250'] },
};

export default function () {
  const key = `${__VU}-${__ITER}`;
  // 2% of customers bounce -> permanent failure -> DLQ
  const customerId = Math.random() < 0.02 ? `bounce-${__VU}` : `cust-${__VU}`;
  const body = JSON.stringify({ customerId, amountCents: 1 + Math.floor(Math.random() * 10000) });
  const params = { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key } };

  const res = http.post(`${BASE}/orders`, body, params);
  check(res, { 'created 201': (r) => r.status === 201 });

  // 10% of requests are client retries with the same key: must replay, not create a new order.
  if (Math.random() < 0.1) {
    const retry = http.post(`${BASE}/orders`, body, params);
    check(retry, {
      'retry replayed': (r) => r.status === 201 && r.headers['Idempotent-Replayed'] === 'true' && r.json('id') === res.json('id'),
    });
  }
}
