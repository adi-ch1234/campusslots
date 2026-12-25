import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const CAPACITY = Number(__ENV.CAPACITY || 20);
const STUDENT_IDS = (__ENV.STUDENT_IDS || '')
  .split(',')
  .map((s) => Number(s.trim()))
  .filter((n) => Number.isInteger(n) && n > 0);

// Tell k6 that 409 Conflict (workshop full) is an EXPECTED business outcome, not a network/server failure.
http.setResponseCallback(http.expectedStatuses(200, 201, 409));

// Custom business metrics printed in k6's final summary
const bookingsCreated = new Counter('bookings_created_201');
const bookingsFull = new Counter('bookings_full_409');
const bookingsUnexpected = new Counter('bookings_unexpected');
const bookingDuration = new Trend('booking_write_duration_ms', true);

export const options = {
  scenarios: {
    flash_sale: {
      executor: 'per-vu-iterations',
      vus: 200,       // 200 concurrent students
      iterations: 1,  // Each student tries to book once, all launching together
      maxDuration: '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'],          // Zero 5xx / timeout / connection failures
    bookings_unexpected: ['count==0'],     // Every single response must be strictly 201 or 409
    bookings_created_201: [`count==${CAPACITY}`], // Strictly CAPACITY seats booked (0% overbooking)
    bookings_full_409: [`count==${200 - CAPACITY}`],
    http_req_duration: ['p(95)<500'],      // Even under 200x single-row lock contention
  },
};

export function setup() {
  if (STUDENT_IDS.length < 200) {
    throw new Error(
      `Need 200 student IDs in STUDENT_IDS env var, got ${STUDENT_IDS.length}`
    );
  }

  // Create a fresh workshop starting 24h from now so every run is cleanly isolated
  const startsAt = new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString();
  const payload = JSON.stringify({
    title: `k6 Flash Sale Contention Test (${Date.now()})`,
    location: 'Main Auditorium',
    starts_at: startsAt,
    capacity: CAPACITY,
  });

  const res = http.post(`${BASE_URL}/v1/workshops`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /v1/workshops' },
  });

  if (res.status !== 201 && res.status !== 200) {
    throw new Error(`setup failed: POST /v1/workshops returned ${res.status}: ${res.body}`);
  }

  const parsed = res.json();
  const workshop = parsed.data || parsed;
  if (!workshop.id) {
    throw new Error(`setup failed: could not find workshop id in response: ${res.body}`);
  }

  console.log(`Created isolated test workshop id=${workshop.id} with capacity=${CAPACITY}`);
  return {
    workshopID: workshop.id,
    runID: `${Date.now()}`,
  };
}

export default function (data) {
  // __VU is 1-indexed (1..200), so every VU maps to a distinct student
  const studentID = STUDENT_IDS[__VU - 1];
  const idempotencyKey = `k6-contention-${data.runID}-vu-${__VU}`;

  const payload = JSON.stringify({
    student_id: studentID,
    workshop_id: data.workshopID,
  });

  const res = http.post(`${BASE_URL}/v1/registrations`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
    },
    tags: { name: 'POST /v1/registrations' },
  });

  bookingDuration.add(res.timings.duration);

  if (res.status === 201) {
    bookingsCreated.add(1);
  } else if (res.status === 409) {
    bookingsFull.add(1);
  } else {
    bookingsUnexpected.add(1);
    console.error(`VU ${__VU} got unexpected status ${res.status}: ${res.body}`);
  }

  check(res, {
    'status is 201 Created or 409 Conflict': (r) => r.status === 201 || r.status === 409,
  });
}

export function teardown(data) {
  console.log(`Flash-sale test complete for workshop_id=${data.workshopID}. Verify SQL invariants now!`);
}