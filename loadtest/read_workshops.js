import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';

export const options = {
  stages: [
    { duration: '10s', target: 20 }, // Warm up connections & populate Redis cache
    { duration: '25s', target: 50 }, // Sustained read load (50 concurrent VUs)
    { duration: '10s', target: 0 },  // Graceful ramp-down
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],   // Less than 1% failed requests
    http_req_duration: ['p(95)<50'],  // 95% of read requests under 50ms
    checks: ['rate>0.99'],            // >99% functional assertions pass
  },
};

// Runs once before load starts to discover valid workshop IDs dynamically.
export function setup() {
  const res = http.get(`${BASE_URL}/v1/workshops`);
  if (res.status !== 200) {
    throw new Error(`setup failed: GET /v1/workshops returned ${res.status}: ${res.body}`);
  }

  const parsed = res.json();
  const list = Array.isArray(parsed)
    ? parsed
    : (parsed.data || parsed.workshops || []);

  const ids = list.map((w) => w.id).filter((id) => id !== undefined && id !== null);
  if (ids.length === 0) {
    throw new Error('setup failed: no workshops found in DB. Create at least 1 workshop first.');
  }

  return { workshopIDs: ids };
}

export default function (data) {
  const ids = data.workshopIDs;
  const id = ids[Math.floor(Math.random() * ids.length)];

  // 80% single-workshop cache-aside reads, 20% list reads (realistic browse traffic)
  if (Math.random() < 0.8) {
    const res = http.get(`${BASE_URL}/v1/workshops/${id}`, {
      tags: { name: 'GET /v1/workshops/{id}' },
    });
    check(res, {
      'GET /v1/workshops/{id} status 200': (r) => r.status === 200,
    });
  } else {
    const res = http.get(`${BASE_URL}/v1/workshops`, {
      tags: { name: 'GET /v1/workshops' },
    });
    check(res, {
      'GET /v1/workshops status 200': (r) => r.status === 200,
    });
  }

  // Short pacing pause prevents exhausting local Windows ephemeral TCP ports
  sleep(0.05);
}