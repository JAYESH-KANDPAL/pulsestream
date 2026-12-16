import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const acceptedCounter = new Counter('ingest_accepted_202');
const rateLimitedCounter = new Counter('ingest_rate_limited_429');

export const options = {
  stages: [
    { duration: '15s', target: 500 },
    { duration: '30s', target: 2000 },
    { duration: '30s', target: 5000 },
    { duration: '30s', target: 5000 },
    { duration: '15s', target: 0 },
  ],
  thresholds: {
    http_req_duration: ['p(95)<250'],
    http_req_failed: ['rate<0.05'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const SERVICES = [
  'auth-service',
  'payment-gateway',
  'order-processor',
  'inventory-api',
  'notification-worker',
];
const LEVELS = ['DEBUG', 'INFO', 'INFO', 'WARN', 'ERROR'];

export default function () {
  const service = SERVICES[Math.floor(Math.random() * SERVICES.length)];
  const level = LEVELS[Math.floor(Math.random() * LEVELS.length)];
  const eventId = `k6-${__VU}-${__ITER}-${Date.now()}`;

  const payload = JSON.stringify({
    event_id: eventId,
    timestamp: new Date().toISOString(),
    service_name: service,
    level: level,
    latency_ms: Number((Math.random() * 120 + 2).toFixed(2)),
    payload: {
      vu: __VU,
      iter: __ITER,
      region: 'us-east-1',
    },
  });

  const res = http.post(`${BASE_URL}/ingest`, payload, {
    headers: { 'Content-Type': 'application/json' },
  });

  if (res.status === 202) {
    acceptedCounter.add(1);
  } else if (res.status === 429) {
    rateLimitedCounter.add(1);
  }

  check(res, {
    'status is 202 or 429': (r) => r.status === 202 || r.status === 429,
  });

  sleep(0.1);
}
