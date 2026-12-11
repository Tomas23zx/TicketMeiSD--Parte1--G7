import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const inventoryUrl = __ENV.INVENTORY_URL || 'http://inventory:8005';
const eventId = __ENV.EVENT_ID || `evt-raft-${Date.now()}`;
const initialStock = Number(__ENV.INITIAL_STOCK || '50000');

const reservedOk = new Counter('raft_reserved_ok_total');
const electionErrors = new Counter('raft_election_errors_503_total');
const stockExhausted = new Counter('raft_stock_exhausted_409_total');
const unexpectedErrors = new Counter('raft_unexpected_errors_total');
const successRate = new Rate('raft_reserve_success_rate');

http.setResponseCallback(http.expectedStatuses(200, 409, 503));

export const options = {
  scenarios: {
    continuous_reservations: {
      executor: 'constant-vus',
      vus: 100,
      duration: __ENV.DURATION || '90s',
    },
  },
};

export function setup() {
  const res = http.post(
    `${inventoryUrl}/inventory/stock`,
    JSON.stringify({ event_id: eventId, total_tickets: initialStock }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  if (res.status !== 200) {
    throw new Error(`Failed to initialize stock: HTTP ${res.status} ${res.body}`);
  }
  return { eventId, initialStock };
}

export default function (data) {
  const res = http.post(
    `${inventoryUrl}/inventory/reserve`,
    JSON.stringify({ event_id: data.eventId, quantity: 1 }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  if (res.status === 200) {
    reservedOk.add(1);
    successRate.add(true);
  } else if (res.status === 503) {
    electionErrors.add(1);
    successRate.add(false);
  } else if (res.status === 409) {
    stockExhausted.add(1);
    successRate.add(false);
  } else {
    unexpectedErrors.add(1);
    successRate.add(false);
  }

  check(res, {
    'status is 200, 409, or 503 (election)': (r) =>
      r.status === 200 || r.status === 409 || r.status === 503,
  });

  sleep(0.05);
}

export function teardown(data) {
  const res = http.get(`${inventoryUrl}/inventory/${data.eventId}`);
  console.log(`Final inventory state for ${data.eventId}: HTTP ${res.status} ${res.body}`);
}
